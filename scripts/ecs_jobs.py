#!/usr/bin/env python3
"""Inspect ECS clusters, services and tasks (one-off jobs).

Terminal:
    python3 scripts/ecs_jobs.py
    python3 scripts/ecs_jobs.py --watch 10
    python3 scripts/ecs_jobs.py --json
    python3 scripts/ecs_jobs.py --cluster sde-airflow-dev-ml --stopped 30

Local web UI:
    python3 scripts/ecs_jobs.py --serve --port 8765

The client uses the normal AWS credential chain (env vars, profile, SSO, or
instance role) and only calls read-only ECS APIs.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import threading
import time
import webbrowser
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, quote, urlparse

try:
    import boto3
    from botocore.exceptions import BotoCoreError, ClientError
except ImportError as exc:  # pragma: no cover - dependency guard
    raise SystemExit(
        "boto3 is required: python3 -m pip install boto3"
    ) from exc

try:
    from rich.console import Console
    from rich.table import Table
except ImportError:  # pragma: no cover - rich is optional
    Console = None  # type: ignore[assignment]
    Table = None  # type: ignore[assignment]


DEFAULT_REGION = "us-east-2"
DEFAULT_STOPPED = 20
DEFAULT_PORT = 8765


# ---------------------------------------------------------------------------
# ECS helpers
# ---------------------------------------------------------------------------
def _chunks(items: list[str], size: int):
    for index in range(0, len(items), size):
        yield items[index : index + size]


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat()
    return str(value)


def _age(value: str | None) -> str:
    if not value:
        return ""
    try:
        then = datetime.fromisoformat(value)
    except ValueError:
        return ""
    delta = datetime.now(timezone.utc) - then
    seconds = max(0, int(delta.total_seconds()))
    if seconds < 60:
        return f"{seconds}s ago"
    if seconds < 3600:
        return f"{seconds // 60}m ago"
    if seconds < 86400:
        return f"{seconds // 3600}h ago"
    return f"{seconds // 86400}d ago"


def _log_url(region: str, group: str | None, stream: str | None) -> str | None:
    if not group or not stream:
        return None
    base = (
        f"https://{region}.console.aws.amazon.com/cloudwatch/home"
        f"?region={region}"
    )
    return (
        f"{base}#logsV2:log-groups/log-group/{quote(group, safe='')}"
        f"/log-events/{quote(stream, safe='')}"
    )


def _task_summary(
    task: dict[str, Any], cluster_name: str, region: str
) -> dict[str, Any]:
    arn = task.get("taskArn", "")
    task_id = arn.rsplit("/", 1)[-1]
    task_def = task.get("taskDefinitionArn", "")
    family_rev = task_def.rsplit("/", 1)[-1]
    family, _, revision = family_rev.partition(":")

    group = task.get("group", "")
    kind = "service" if group.startswith("service:") else "job"
    service = group.split(":", 1)[1] if kind == "service" else None

    containers = task.get("containers") or []
    exit_code = None
    for container in containers:
        if container.get("exitCode") is not None:
            exit_code = container["exitCode"]
            break

    log_group = None
    log_stream = None
    for container in containers:
        options = (container.get("logConfiguration") or {}).get("options") or {}
        if options.get("awslogs-group"):
            log_group = options["awslogs-group"]
            prefix = options.get("awslogs-stream-prefix")
            if prefix:
                log_stream = f"{prefix}/{container.get('name', '')}/{task_id}"
            break

    return {
        "cluster": cluster_name,
        "task_id": task_id,
        "task_arn": arn,
        "family": family,
        "revision": revision,
        "group": group,
        "kind": kind,
        "service": service,
        "last_status": task.get("lastStatus"),
        "desired_status": task.get("desiredStatus"),
        "health_status": task.get("healthStatus"),
        "launch_type": task.get("launchType")
        or task.get("capacityProviderName"),
        "cpu": task.get("cpu"),
        "memory": task.get("memory"),
        "started_at": _iso(task.get("startedAt")),
        "stopped_at": _iso(task.get("stoppedAt")),
        "created_at": _iso(task.get("createdAt")),
        "stopped_reason": task.get("stoppedReason"),
        "exit_code": exit_code,
        "log_group": log_group,
        "log_stream": log_stream,
        "log_url": _log_url(region, log_group, log_stream),
        "containers": [
            {
                "name": container.get("name"),
                "last_status": container.get("lastStatus"),
                "exit_code": container.get("exitCode"),
                "reason": container.get("reason"),
            }
            for container in containers
        ],
    }


def _describe_tasks(
    ecs: Any, cluster: str, task_arns: list[str]
) -> list[dict[str, Any]]:
    tasks: list[dict[str, Any]] = []
    for batch in _chunks(task_arns, 100):
        response = ecs.describe_tasks(cluster=cluster, tasks=batch)
        tasks.extend(response.get("tasks", []))
    return tasks


def _list_task_arns(
    ecs: Any,
    cluster: str,
    desired_status: str,
    limit: int | None = None,
) -> list[str]:
    config: dict[str, int] = {"PageSize": 100}
    if limit:
        config["MaxItems"] = limit
    arns: list[str] = []
    paginator = ecs.get_paginator("list_tasks")
    for page in paginator.paginate(
        cluster=cluster,
        desiredStatus=desired_status,
        PaginationConfig=config,
    ):
        arns.extend(page.get("taskArns", []))
    return arns


def build_snapshot(
    region: str,
    clusters: list[str] | None = None,
    stopped_limit: int = DEFAULT_STOPPED,
) -> dict[str, Any]:
    """Return a JSON-serialisable view of clusters, services and tasks."""
    ecs = boto3.client("ecs", region_name=region)
    errors: list[str] = []

    if clusters:
        cluster_refs = list(clusters)
    else:
        cluster_refs = []
        try:
            for page in ecs.get_paginator("list_clusters").paginate():
                cluster_refs.extend(page.get("clusterArns", []))
        except (BotoCoreError, ClientError) as exc:
            return {
                "generated_at": _iso(datetime.now(timezone.utc)),
                "region": region,
                "clusters": [],
                "services": [],
                "running": [],
                "stopped": [],
                "errors": [f"cannot list clusters: {exc}"],
            }

    clusters_out: list[dict[str, Any]] = []
    services_out: list[dict[str, Any]] = []
    running_out: list[dict[str, Any]] = []
    stopped_out: list[dict[str, Any]] = []

    for ref in cluster_refs:
        fallback_name = ref.rsplit("/", 1)[-1]
        try:
            response = ecs.describe_clusters(clusters=[ref])
        except (BotoCoreError, ClientError) as exc:
            errors.append(f"{fallback_name}: {exc}")
            continue

        for failure in response.get("failures", []):
            errors.append(
                f"{fallback_name}: {failure.get('reason', 'not found')}"
            )

        described = response.get("clusters") or []
        if not described:
            continue

        cluster = described[0]
        cluster_name = cluster.get("clusterName", fallback_name)
        clusters_out.append(
            {
                "name": cluster_name,
                "arn": cluster.get("clusterArn"),
                "status": cluster.get("status"),
                "running_tasks": cluster.get("runningTasksCount", 0),
                "pending_tasks": cluster.get("pendingTasksCount", 0),
                "active_services": cluster.get("activeServicesCount", 0),
                "registered_instances": cluster.get(
                    "registeredContainerInstancesCount", 0
                ),
            }
        )

        # Services ---------------------------------------------------------
        try:
            service_arns: list[str] = []
            for page in ecs.get_paginator("list_services").paginate(
                cluster=ref
            ):
                service_arns.extend(page.get("serviceArns", []))

            for batch in _chunks(service_arns, 10):
                response = ecs.describe_services(
                    cluster=ref, services=batch
                )
                for service in response.get("services", []):
                    deployments = service.get("deployments") or []
                    services_out.append(
                        {
                            "cluster": cluster_name,
                            "name": service.get("serviceName"),
                            "status": service.get("status"),
                            "desired": service.get("desiredCount", 0),
                            "running": service.get("runningCount", 0),
                            "pending": service.get("pendingCount", 0),
                            "task_definition": service.get(
                                "taskDefinition"
                            ),
                            "launch_type": service.get("launchType"),
                            "rollout_state": (
                                deployments[0].get("rolloutState")
                                if deployments
                                else None
                            ),
                            "created_at": _iso(service.get("createdAt")),
                        }
                    )
                for failure in response.get("failures", []):
                    errors.append(
                        f"{cluster_name} service "
                        f"{failure.get('arn', '?')}: "
                        f"{failure.get('reason', 'unknown')}"
                    )
        except (BotoCoreError, ClientError) as exc:
            errors.append(f"{cluster_name} services: {exc}")

        # Tasks ------------------------------------------------------------
        try:
            running_arns = _list_task_arns(ecs, ref, "RUNNING")
            for task in _describe_tasks(ecs, ref, running_arns):
                running_out.append(
                    _task_summary(task, cluster_name, region)
                )
        except (BotoCoreError, ClientError) as exc:
            errors.append(f"{cluster_name} running tasks: {exc}")

        try:
            # Fetch a few pages, then keep the most recently stopped ones.
            stopped_arns = _list_task_arns(
                ecs,
                ref,
                "STOPPED",
                limit=max(stopped_limit * 3, 100),
            )
            for task in _describe_tasks(ecs, ref, stopped_arns):
                stopped_out.append(
                    _task_summary(task, cluster_name, region)
                )
        except (BotoCoreError, ClientError) as exc:
            errors.append(f"{cluster_name} stopped tasks: {exc}")

    running_out.sort(key=lambda task: task.get("started_at") or "", reverse=True)
    stopped_out.sort(key=lambda task: task.get("stopped_at") or "", reverse=True)

    return {
        "generated_at": _iso(datetime.now(timezone.utc)),
        "region": region,
        "clusters": clusters_out,
        "services": services_out,
        "running": running_out,
        "stopped": stopped_out[:stopped_limit],
        "errors": errors,
    }


# ---------------------------------------------------------------------------
# Terminal rendering
# ---------------------------------------------------------------------------
def _short_task_definition(arn: str | None) -> str:
    return (arn or "").rsplit("/", 1)[-1]


def _make_console() -> Any | None:
    if Console is None:
        return None
    width = shutil.get_terminal_size((160, 24)).columns
    if not sys.stdout.isatty():
        width = max(width, 200)
    return Console(width=max(120, width))


def _render(snapshot: dict[str, Any], console: Any | None = None) -> None:
    if Console is None or Table is None:
        _render_plain(snapshot)
        return

    console = console or _make_console()
    console.print(
        f"[bold]ECS[/bold] region=[cyan]{snapshot['region']}[/cyan]  "
        f"generated={snapshot['generated_at']}"
    )
    for error in snapshot.get("errors", []):
        console.print(f"[red]! {error}[/red]")

    clusters = snapshot.get("clusters", [])
    if not clusters:
        console.print("[yellow]No clusters found.[/yellow]")
        return

    for cluster in clusters:
        console.print(
            f"[bold]{cluster['name']}[/bold]  "
            f"status={cluster['status']}  "
            f"running={cluster['running_tasks']}  "
            f"pending={cluster['pending_tasks']}  "
            f"services={cluster['active_services']}"
        )

    services = snapshot.get("services", [])
    if services:
        table = Table(title="Services", header_style="bold")
        for column in (
            "Cluster",
            "Service",
            "Status",
            "Desired",
            "Running",
            "Pending",
            "Rollout",
            "Task definition",
        ):
            table.add_column(column)
        for service in services:
            table.add_row(
                service["cluster"],
                service["name"] or "",
                service["status"] or "",
                str(service["desired"]),
                str(service["running"]),
                str(service["pending"]),
                service["rollout_state"] or "",
                _short_task_definition(service["task_definition"]),
            )
        console.print(table)

    running = snapshot.get("running", [])
    if running:
        table = Table(title="Running / pending tasks", header_style="bold")
        for column in (
            "Cluster",
            "Task",
            "Kind",
            "Family",
            "Status",
            "Started",
            "Logs",
        ):
            table.add_column(column)
        for task in running:
            table.add_row(
                task["cluster"],
                task["task_id"],
                task["kind"],
                task["family"],
                task["last_status"] or "",
                f"{task['started_at'] or ''} "
                f"({_age(task['started_at'])})",
                (
                    f"[link={task['log_url']}]logs[/link]"
                    if task["log_url"]
                    else ""
                ),
            )
        console.print(table)

    stopped = snapshot.get("stopped", [])
    if stopped:
        table = Table(title="Recent stopped tasks", header_style="bold")
        for column in (
            "Cluster",
            "Task",
            "Kind",
            "Family",
            "Stopped",
            "Exit",
            "Reason",
            "Logs",
        ):
            table.add_column(column)
        for task in stopped:
            exit_code = task["exit_code"]
            exit_text = "" if exit_code is None else str(exit_code)
            if exit_code not in (None, 0):
                exit_text = f"[red]{exit_code}[/red]"
            table.add_row(
                task["cluster"],
                task["task_id"],
                task["kind"],
                task["family"],
                f"{task['stopped_at'] or ''} "
                f"({_age(task['stopped_at'])})",
                exit_text,
                (task["stopped_reason"] or "")[:80],
                (
                    f"[link={task['log_url']}]logs[/link]"
                    if task["log_url"]
                    else ""
                ),
            )
        console.print(table)


def _render_plain(snapshot: dict[str, Any]) -> None:
    print(
        f"ECS region={snapshot['region']} "
        f"generated={snapshot['generated_at']}"
    )
    for error in snapshot.get("errors", []):
        print(f"! {error}")

    for cluster in snapshot.get("clusters", []):
        print(
            f"\n{cluster['name']} status={cluster['status']} "
            f"running={cluster['running_tasks']} "
            f"pending={cluster['pending_tasks']} "
            f"services={cluster['active_services']}"
        )

    services = snapshot.get("services", [])
    if services:
        print("\nSERVICES")
        for service in services:
            print(
                f"  {service['cluster']:<24} "
                f"{service['name']:<44} "
                f"{service['status']:<8} "
                f"desired={service['desired']} "
                f"running={service['running']} "
                f"pending={service['pending']} "
                f"{_short_task_definition(service['task_definition'])}"
            )

    running = snapshot.get("running", [])
    if running:
        print("\nRUNNING / PENDING TASKS")
        for task in running:
            print(
                f"  {task['cluster']:<24} {task['task_id']:<40} "
                f"{task['kind']:<7} {task['family']:<36} "
                f"{task['last_status']:<10} "
                f"{task['started_at'] or ''}"
            )
            if task["log_url"]:
                print(f"    {task['log_url']}")

    stopped = snapshot.get("stopped", [])
    if stopped:
        print("\nRECENT STOPPED TASKS")
        for task in stopped:
            print(
                f"  {task['cluster']:<24} {task['task_id']:<40} "
                f"{task['kind']:<7} {task['family']:<36} "
                f"exit={task['exit_code']} "
                f"{task['stopped_at'] or ''} "
                f"{task['stopped_reason'] or ''}"
            )
            if task["log_url"]:
                print(f"    {task['log_url']}")


# ---------------------------------------------------------------------------
# Web UI
# ---------------------------------------------------------------------------
HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>ECS jobs &amp; services</title>
<style>
  :root {
    color-scheme: dark;
    --bg: #0f1115; --panel: #171a21; --line: #2a2f3a;
    --text: #e6e8ee; --muted: #9aa3b2; --accent: #58a6ff;
    --ok: #3fb950; --warn: #d29922; --bad: #f85149;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0; background: var(--bg); color: var(--text);
    font: 14px/1.45 ui-sans-serif, -apple-system, BlinkMacSystemFont,
      "Segoe UI", sans-serif;
  }
  header {
    position: sticky; top: 0; z-index: 2; padding: 18px 24px;
    background: rgba(15, 17, 21, .94); border-bottom: 1px solid var(--line);
    backdrop-filter: blur(8px);
  }
  h1 { margin: 0 0 4px; font-size: 18px; letter-spacing: -.01em; }
  h2 { margin: 26px 24px 10px; font-size: 15px; color: var(--muted); }
  .meta { color: var(--muted); font-size: 12px; }
  .controls {
    display: flex; flex-wrap: wrap; gap: 12px; align-items: center;
    margin-top: 12px;
  }
  input[type=search] {
    width: min(360px, 50vw); padding: 8px 10px; border-radius: 8px;
    border: 1px solid var(--line); background: var(--panel); color: var(--text);
  }
  button {
    padding: 8px 12px; border-radius: 8px; border: 1px solid var(--line);
    background: var(--panel); color: var(--text); cursor: pointer;
  }
  button:hover { border-color: var(--accent); }
  label { color: var(--muted); font-size: 13px; }
  .cards {
    display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
    gap: 12px; padding: 0 24px;
  }
  .card {
    background: var(--panel); border: 1px solid var(--line);
    border-radius: 10px; padding: 14px 16px;
  }
  .card .name { font-weight: 600; margin-bottom: 6px; }
  .card .stats { color: var(--muted); font-size: 13px; }
  .table-wrap {
    margin: 0 24px; overflow-x: auto; border: 1px solid var(--line);
    border-radius: 10px; background: var(--panel);
  }
  table { width: 100%; border-collapse: collapse; }
  th, td {
    padding: 9px 12px; border-bottom: 1px solid var(--line);
    text-align: left; vertical-align: top; white-space: nowrap;
  }
  th {
    color: var(--muted); font-size: 11px; text-transform: uppercase;
    letter-spacing: .05em; font-weight: 600;
  }
  tr:last-child td { border-bottom: 0; }
  tbody tr:hover td { background: #1b1f27; }
  a { color: var(--accent); text-decoration: none; }
  a:hover { text-decoration: underline; }
  .pill {
    display: inline-block; padding: 2px 8px; border-radius: 999px;
    font-size: 11px; font-weight: 600; border: 1px solid transparent;
  }
  .pill.RUNNING { color: var(--ok); background: #12261a; }
  .pill.PENDING, .pill.PROVISIONING { color: var(--warn); background: #2a2110; }
  .pill.STOPPED { color: var(--muted); background: #1d2129; }
  .pill.FAILED, .pill.DEPROVISIONING { color: var(--bad); background: #2a1315; }
  .pill.UNKNOWN { color: var(--muted); background: #1d2129; }
  .exit-ok { color: var(--ok); }
  .exit-bad { color: var(--bad); font-weight: 600; }
  .muted { color: var(--muted); }
  .error {
    margin: 14px 24px 0; padding: 10px 12px; border-radius: 8px;
    border: 1px solid #5c2226; background: #2a1315; color: #ffb4ab;
    white-space: pre-wrap;
  }
  .hidden { display: none; }
  footer { padding: 28px 24px 40px; color: var(--muted); font-size: 12px; }
  @media (max-width: 640px) {
    header { padding: 14px 16px; }
    h2, .cards, .table-wrap { margin-left: 16px; margin-right: 16px; }
    h2 { margin-left: 16px; }
  }
</style>
</head>
<body>
<header>
  <h1>ECS jobs &amp; services</h1>
  <div class="meta">
    <span id="region">—</span> · updated <span id="updated">never</span>
  </div>
  <div class="controls">
    <input id="q" type="search" placeholder="Filter by task, family, service…">
    <label><input id="auto" type="checkbox" checked> auto-refresh 10s</label>
    <button id="refresh">Refresh</button>
  </div>
</header>

<div id="error" class="error hidden"></div>
<section id="clusters" class="cards"></section>

<section>
  <h2>Services</h2>
  <div class="table-wrap">
    <table>
      <thead><tr>
        <th>Cluster</th><th>Service</th><th>Status</th><th>Desired</th>
        <th>Running</th><th>Pending</th><th>Rollout</th><th>Task definition</th>
      </tr></thead>
      <tbody id="services"></tbody>
    </table>
  </div>
</section>

<section>
  <h2>Running / pending tasks</h2>
  <div class="table-wrap">
    <table>
      <thead><tr>
        <th>Cluster</th><th>Task</th><th>Kind</th><th>Family</th>
        <th>Status</th><th>Started</th><th>Logs</th>
      </tr></thead>
      <tbody id="running"></tbody>
    </table>
  </div>
</section>

<section>
  <h2>Recent stopped tasks</h2>
  <div class="table-wrap">
    <table>
      <thead><tr>
        <th>Cluster</th><th>Task</th><th>Kind</th><th>Family</th>
        <th>Stopped</th><th>Exit</th><th>Reason</th><th>Logs</th>
      </tr></thead>
      <tbody id="stopped"></tbody>
    </table>
  </div>
</section>

<footer>
  Read-only ECS snapshot. Links open CloudWatch Logs in the AWS console.
</footer>

<script>
const q = document.getElementById('q');
const auto = document.getElementById('auto');
let timer = null;

function esc(value) {
  return String(value ?? '').replace(/[&<>"']/g, (ch) => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
  }[ch]));
}

function pill(status) {
  const known = ['RUNNING', 'PENDING', 'PROVISIONING', 'STOPPED',
                 'DEPROVISIONING', 'FAILED'];
  const cls = known.includes(status) ? status : 'UNKNOWN';
  return `<span class="pill ${cls}">${esc(status || '—')}</span>`;
}

function fmt(iso) {
  if (!iso) return '—';
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return esc(iso);
  return `<span title="${esc(iso)}">${esc(date.toLocaleString())}</span>`;
}

function age(iso) {
  if (!iso) return '';
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return '';
  const seconds = Math.max(0, Math.floor((Date.now() - date.getTime()) / 1000));
  if (seconds < 60) return `${seconds}s ago`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m ago`;
  if (seconds < 86400) return `${Math.floor(seconds / 3600)}h ago`;
  return `${Math.floor(seconds / 86400)}d ago`;
}

function logs(url) {
  return url
    ? `<a href="${esc(url)}" target="_blank" rel="noreferrer">logs</a>`
    : '<span class="muted">—</span>';
}

function shortTd(arn) {
  return esc((arn || '').split('/').pop());
}

function row(cells, search) {
  return `<tr data-search="${esc(search.toLowerCase())}">${cells.join('')}</tr>`;
}

function empty(cols, text) {
  return `<tr><td colspan="${cols}" class="muted">${esc(text)}</td></tr>`;
}

function render(snapshot) {
  document.getElementById('region').textContent = snapshot.region || '—';
  document.getElementById('updated').textContent =
    new Date(snapshot.generated_at).toLocaleTimeString();

  const error = document.getElementById('error');
  const errors = snapshot.errors || [];
  if (errors.length) {
    error.textContent = errors.join('\\n');
    error.classList.remove('hidden');
  } else {
    error.classList.add('hidden');
  }

  document.getElementById('clusters').innerHTML = (snapshot.clusters || [])
    .map((cluster) => `
      <div class="card">
        <div class="name">${esc(cluster.name)}</div>
        <div class="stats">
          ${esc(cluster.status || '—')} ·
          ${cluster.running_tasks} running ·
          ${cluster.pending_tasks} pending ·
          ${cluster.active_services} services
        </div>
      </div>`)
    .join('');

  const services = snapshot.services || [];
  document.getElementById('services').innerHTML = services.length
    ? services.map((service) => row([
        `<td>${esc(service.cluster)}</td>`,
        `<td>${esc(service.name)}</td>`,
        `<td>${pill(service.status)}</td>`,
        `<td>${service.desired}</td>`,
        `<td>${service.running}</td>`,
        `<td>${service.pending}</td>`,
        `<td>${esc(service.rollout_state || '—')}</td>`,
        `<td>${shortTd(service.task_definition)}</td>`
      ], [service.cluster, service.name, service.status,
          service.task_definition].join(' '))).join('')
    : empty(8, 'No services');

  const running = snapshot.running || [];
  document.getElementById('running').innerHTML = running.length
    ? running.map((task) => row([
        `<td>${esc(task.cluster)}</td>`,
        `<td>${esc(task.task_id)}</td>`,
        `<td>${esc(task.kind)}</td>`,
        `<td>${esc(task.family)}</td>`,
        `<td>${pill(task.last_status)}</td>`,
        `<td>${fmt(task.started_at)} <span class="muted">${age(task.started_at)}</span></td>`,
        `<td>${logs(task.log_url)}</td>`
      ], [task.cluster, task.task_id, task.kind, task.family,
          task.service, task.last_status].join(' '))).join('')
    : empty(7, 'No running tasks');

  const stopped = snapshot.stopped || [];
  document.getElementById('stopped').innerHTML = stopped.length
    ? stopped.map((task) => {
        const code = task.exit_code;
        const exit = code === null || code === undefined
          ? '<span class="muted">—</span>'
          : `<span class="${code === 0 ? 'exit-ok' : 'exit-bad'}">${code}</span>`;
        return row([
          `<td>${esc(task.cluster)}</td>`,
          `<td>${esc(task.task_id)}</td>`,
          `<td>${esc(task.kind)}</td>`,
          `<td>${esc(task.family)}</td>`,
          `<td>${fmt(task.stopped_at)} <span class="muted">${age(task.stopped_at)}</span></td>`,
          `<td>${exit}</td>`,
          `<td title="${esc(task.stopped_reason || '')}">${esc((task.stopped_reason || '—').slice(0, 90))}</td>`,
          `<td>${logs(task.log_url)}</td>`
        ], [task.cluster, task.task_id, task.kind, task.family,
            task.service, task.stopped_reason, String(code)].join(' '));
      }).join('')
    : empty(8, 'No stopped tasks');

  applyFilter();
}

function applyFilter() {
  const needle = q.value.trim().toLowerCase();
  document.querySelectorAll('tbody tr[data-search]').forEach((tr) => {
    tr.style.display =
      !needle || tr.dataset.search.includes(needle) ? '' : 'none';
  });
}

async function load() {
  const button = document.getElementById('refresh');
  button.disabled = true;
  try {
    const response = await fetch('/api/snapshot', { cache: 'no-store' });
    if (!response.ok) {
      const body = await response.text();
      throw new Error(`HTTP ${response.status}: ${body.slice(0, 300)}`);
    }
    render(await response.json());
  } catch (error) {
    const banner = document.getElementById('error');
    banner.textContent = String(error);
    banner.classList.remove('hidden');
  } finally {
    button.disabled = false;
  }
}

function setAutoRefresh() {
  if (timer) clearInterval(timer);
  timer = auto.checked ? setInterval(load, 10000) : null;
}

q.addEventListener('input', applyFilter);
auto.addEventListener('change', setAutoRefresh);
document.getElementById('refresh').addEventListener('click', load);

load();
setAutoRefresh();
</script>
</body>
</html>
"""


class _Server(ThreadingHTTPServer):
    region: str
    clusters: list[str] | None
    stopped_limit: int


class _Handler(BaseHTTPRequestHandler):
    server: _Server

    def do_GET(self) -> None:  # noqa: N802 - stdlib naming
        parsed = urlparse(self.path)
        if parsed.path == "/api/snapshot":
            query = parse_qs(parsed.query)
            region = query.get("region", [self.server.region])[0]
            clusters = query.get("cluster") or self.server.clusters
            try:
                stopped = int(
                    query.get("stopped", [self.server.stopped_limit])[0]
                )
            except ValueError:
                stopped = self.server.stopped_limit
            try:
                self._send_json(
                    build_snapshot(region, clusters, stopped)
                )
            except Exception as exc:  # noqa: BLE001 - surface to the UI
                self._send_json({"error": str(exc)}, status=500)
            return

        if parsed.path in ("/", "/index.html"):
            self._send_html(HTML)
            return

        if parsed.path == "/health":
            self._send_json({"status": "ok"})
            return

        self.send_error(404)

    def log_message(self, format: str, *args: Any) -> None:
        # Keep the terminal quiet; errors are still shown by the UI.
        return

    def _send_json(
        self, payload: dict[str, Any], status: int = 200
    ) -> None:
        body = json.dumps(payload, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_html(self, body: str) -> None:
        encoded = body.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


def _serve(args: argparse.Namespace) -> None:
    server = _Server((args.host, args.port), _Handler)
    server.region = args.region
    server.clusters = args.clusters
    server.stopped_limit = args.stopped
    url = f"http://{args.host}:{args.port}"
    print(f"ECS UI on {url}  (Ctrl-C to stop)")
    if args.host not in {"127.0.0.1", "localhost", "::1"}:
        print(
            "WARNING: this UI has no authentication; bind to localhost "
            "unless it is behind a trusted network or proxy."
        )
    if not args.no_open:
        threading.Timer(0.6, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Show ECS clusters, services and tasks (one-off jobs). "
            "Uses the normal AWS credential chain."
        )
    )
    parser.add_argument(
        "--region",
        default=os.getenv("AWS_REGION", DEFAULT_REGION),
        help=f"AWS region (default: {DEFAULT_REGION})",
    )
    parser.add_argument(
        "--cluster",
        action="append",
        dest="clusters",
        metavar="NAME_OR_ARN",
        help="Limit to a cluster; repeat for multiple clusters",
    )
    parser.add_argument(
        "--stopped",
        type=int,
        default=DEFAULT_STOPPED,
        metavar="N",
        help=f"Number of recent stopped tasks (default: {DEFAULT_STOPPED})",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print the snapshot as JSON instead of tables",
    )
    parser.add_argument(
        "--watch",
        type=float,
        metavar="SECONDS",
        help="Refresh the terminal view every N seconds",
    )
    parser.add_argument(
        "--serve",
        action="store_true",
        help="Start the local web UI",
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Web UI bind host (default: 127.0.0.1)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=DEFAULT_PORT,
        help=f"Web UI port (default: {DEFAULT_PORT})",
    )
    parser.add_argument(
        "--no-open",
        action="store_true",
        help="Do not open the browser when starting the UI",
    )
    args = parser.parse_args(argv)
    if args.watch and args.json:
        parser.error("--watch and --json cannot be combined")
    if args.stopped < 1:
        parser.error("--stopped must be at least 1")
    return args


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)

    if args.serve:
        _serve(args)
        return 0

    if args.watch:
        console = _make_console()
        try:
            while True:
                snapshot = build_snapshot(
                    args.region, args.clusters, args.stopped
                )
                if console is not None:
                    console.clear()
                else:
                    print("\033[2J\033[H", end="")
                _render(snapshot, console)
                time.sleep(args.watch)
        except KeyboardInterrupt:
            return 0

    snapshot = build_snapshot(args.region, args.clusters, args.stopped)
    if args.json:
        print(json.dumps(snapshot, indent=2, default=str))
    else:
        _render(snapshot)
    return 0


if __name__ == "__main__":
    sys.exit(main())
