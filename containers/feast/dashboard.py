"""
Read-only Feast feature catalog dashboard.

The Feast materialize task publishes the registry to S3 after `feast apply`.
This service downloads that registry, reads it with the Feast SDK, and exposes
the feature views, entities, and data sources as a searchable catalog. It never
writes to the registry or the online store.

Endpoints:
    GET /             searchable HTML catalog
    GET /api/catalog  JSON catalog (optional ?q= filter)
    GET /health       liveness/readiness for the ALB

Environment:
    ML_S3_BUCKET                  bucket holding the published registry
    FEAST_REGISTRY_S3_KEY         registry object key (default feast/registry.db)
    FEAST_PROJECT                 Feast project name (default instacart)
    FEAST_REGISTRY_REFRESH_SECONDS refresh interval (default 60)
    FEAST_DASHBOARD_DIR           scratch directory (default /tmp/feast-dashboard)
"""

from __future__ import annotations

import json
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import boto3
import yaml
from botocore.config import Config
from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse

AWS_REGION = os.getenv("AWS_REGION", "us-east-2")
S3_BUCKET = os.environ["ML_S3_BUCKET"]
REGISTRY_KEY = os.getenv("FEAST_REGISTRY_S3_KEY", "feast/registry.db")
PROJECT = os.getenv("FEAST_PROJECT", "instacart")
REFRESH_SECONDS = int(os.getenv("FEAST_REGISTRY_REFRESH_SECONDS", "60"))
WORK_DIR = Path(os.getenv("FEAST_DASHBOARD_DIR", "/tmp/feast-dashboard"))

app = FastAPI(title="Feast feature catalog", docs_url=None, redoc_url=None)

_lock = threading.Lock()
_cache: dict[str, Any] = {
    "at": 0.0,
    "attempted_at": 0.0,
    "catalog": None,
    "error": "registry not loaded yet",
}
# Don't hammer S3 when the Feast step hasn't published a registry yet.
MIN_RETRY_SECONDS = 10


def _download_registry() -> Path:
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    local = WORK_DIR / "registry.db"
    s3 = boto3.client(
        "s3",
        region_name=AWS_REGION,
        config=Config(
            connect_timeout=3,
            read_timeout=10,
            retries={"max_attempts": 2},
        ),
    )
    s3.download_file(S3_BUCKET, REGISTRY_KEY, str(local))
    return local


def _write_config(repo_dir: Path, registry: Path) -> None:
    """Minimal repo config: the dashboard only needs the registry, not Postgres."""
    config = {
        "project": PROJECT,
        "provider": "local",
        "registry": str(registry),
        "offline_store": {"type": "file"},
        "online_store": {"type": "sqlite", "path": str(repo_dir / "online.db")},
        "entity_key_serialization_version": 3,
    }
    (repo_dir / "feature_store.yaml").write_text(
        yaml.safe_dump(config, sort_keys=False)
    )


def _ttl_days(ttl: Any) -> float | None:
    if ttl is None:
        return None
    seconds = getattr(ttl, "total_seconds", None)
    return round(seconds() / 86400, 2) if seconds else None


def _source_summary(source: Any) -> dict[str, Any] | None:
    if source is None:
        return None
    path = getattr(source, "path", None)
    return {
        "name": getattr(source, "name", "") or "",
        "type": type(source).__name__,
        "path": str(path) if path is not None else "",
    }


def _feature_view_summary(fv: Any) -> dict[str, Any]:
    features = []
    for field in getattr(fv, "features", []) or []:
        dtype = getattr(field, "dtype", None)
        features.append(
            {
                "name": getattr(field, "name", ""),
                "dtype": str(dtype) if dtype is not None else "",
            }
        )
    return {
        "name": fv.name,
        "entities": list(getattr(fv, "entities", []) or []),
        "features": features,
        "ttl_days": _ttl_days(getattr(fv, "ttl", None)),
        "online": bool(getattr(fv, "online", False)),
        "source": _source_summary(getattr(fv, "source", None)),
        "tags": dict(getattr(fv, "tags", {}) or {}),
    }


def _entity_summary(entity: Any) -> dict[str, Any]:
    value_type = getattr(entity, "value_type", None)
    return {
        "name": entity.name,
        "join_keys": list(getattr(entity, "join_keys", []) or []),
        "value_type": getattr(value_type, "name", str(value_type or "")),
        "description": getattr(entity, "description", "") or "",
        "tags": dict(getattr(entity, "tags", {}) or {}),
    }


def _data_source_summary(source: Any) -> dict[str, Any]:
    summary = _source_summary(source) or {}
    summary["timestamp_field"] = getattr(source, "timestamp_field", "") or ""
    summary["tags"] = dict(getattr(source, "tags", {}) or {})
    return summary


def _build_catalog() -> dict[str, Any]:
    from feast import FeatureStore

    registry = _download_registry()
    repo_dir = WORK_DIR / "repo"
    repo_dir.mkdir(parents=True, exist_ok=True)
    _write_config(repo_dir, registry)

    store = FeatureStore(repo_path=str(repo_dir))
    # `list_data_sources` is present across the pinned Feast range; guard it
    # anyway so an older registry SDK still renders the feature views.
    list_sources = getattr(store, "list_data_sources", None)
    sources = list_sources() if callable(list_sources) else []
    return {
        "project": PROJECT,
        "registry_object": f"s3://{S3_BUCKET}/{REGISTRY_KEY}",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "feature_views": [
            _feature_view_summary(fv) for fv in store.list_feature_views()
        ],
        "entities": [
            _entity_summary(entity) for entity in store.list_entities()
        ],
        "data_sources": [_data_source_summary(source) for source in sources],
    }


def _catalog(load: bool = True) -> tuple[dict[str, Any] | None, str | None]:
    now = time.time()
    with _lock:
        fresh = _cache["catalog"] is not None and now - _cache["at"] < REFRESH_SECONDS
        if fresh or not load:
            return _cache["catalog"], _cache["error"]
        if now - _cache["attempted_at"] < MIN_RETRY_SECONDS:
            return _cache["catalog"], _cache["error"]
        _cache["attempted_at"] = now
        try:
            catalog = _build_catalog()
            _cache.update(at=now, catalog=catalog, error=None)
        except Exception as exc:  # noqa: BLE001 - surface the reason in the UI
            _cache["error"] = f"{type(exc).__name__}: {exc}"
        return _cache["catalog"], _cache["error"]


def _filter(catalog: dict[str, Any], query: str) -> dict[str, Any]:
    if not query:
        return catalog
    needle = query.lower()

    def keep(item: Any) -> bool:
        return needle in json.dumps(item, default=str).lower()

    return {
        **catalog,
        "query": query,
        "feature_views": [fv for fv in catalog["feature_views"] if keep(fv)],
        "entities": [entity for entity in catalog["entities"] if keep(entity)],
        "data_sources": [
            source for source in catalog["data_sources"] if keep(source)
        ],
    }


@app.get("/health")
def health() -> dict[str, Any]:
    # Never trigger a download from the ALB health check: the task must stay
    # healthy even before the first Feast run has published a registry.
    catalog, error = _catalog(load=False)
    return {
        "status": "ok",
        "registry_loaded": catalog is not None,
        "registry_object": f"s3://{S3_BUCKET}/{REGISTRY_KEY}",
        "error": error,
    }


@app.get("/api/catalog")
def api_catalog(q: str = Query(default="", max_length=200)) -> dict[str, Any]:
    catalog, error = _catalog()
    if catalog is None:
        return {
            "project": PROJECT,
            "registry_object": f"s3://{S3_BUCKET}/{REGISTRY_KEY}",
            "error": error,
            "feature_views": [],
            "entities": [],
            "data_sources": [],
        }
    return _filter(catalog, q.strip())


@app.get("/", response_class=HTMLResponse)
def index() -> str:
    return HTML


HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Feast feature catalog</title>
<style>
  :root { color-scheme: light dark; }
  * { box-sizing: border-box; }
  body { margin: 0; font: 15px/1.5 ui-sans-serif, system-ui, -apple-system, sans-serif; }
  header { padding: 24px clamp(16px, 4vw, 48px) 12px; border-bottom: 1px solid #8883; }
  h1 { margin: 0 0 4px; font-size: 22px; }
  .meta { margin: 0 0 16px; opacity: .72; font-size: 13px; }
  input[type=search] { width: 100%; max-width: 640px; padding: 10px 12px; font: inherit;
    border: 1px solid #8886; border-radius: 8px; background: transparent; color: inherit; }
  main { padding: 20px clamp(16px, 4vw, 48px) 48px; }
  section { margin-bottom: 32px; }
  h2 { font-size: 16px; text-transform: uppercase; letter-spacing: .06em; opacity: .7;
    margin: 0 0 10px; }
  h2 .count { font-weight: 400; opacity: .7; }
  .grid { display: grid; gap: 12px; grid-template-columns: repeat(auto-fill, minmax(280px, 1fr)); }
  .card { border: 1px solid #8884; border-radius: 10px; padding: 14px 16px; }
  .card h3 { margin: 0 0 6px; font-size: 15px; }
  .card p { margin: 2px 0; font-size: 13px; opacity: .8; }
  .pill { display: inline-block; margin: 2px 4px 2px 0; padding: 1px 7px; font-size: 12px;
    border: 1px solid #8885; border-radius: 999px; }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th, td { text-align: left; padding: 5px 8px; border-bottom: 1px solid #8883; }
  th { opacity: .65; font-weight: 500; }
  .empty { opacity: .65; font-style: italic; }
  code { font-size: 12px; }
</style>
</head>
<body>
<header>
  <h1>Feast feature catalog</h1>
  <p class="meta" id="meta">Loading registry…</p>
  <input id="q" type="search" placeholder="Search feature views, entities, features, sources…" autofocus>
</header>
<main>
  <section>
    <h2>Feature views <span class="count" id="fv-count"></span></h2>
    <div class="grid" id="fvs"></div>
  </section>
  <section>
    <h2>Entities <span class="count" id="entity-count"></span></h2>
    <div class="grid" id="entities"></div>
  </section>
  <section>
    <h2>Data sources <span class="count" id="source-count"></span></h2>
    <div class="grid" id="sources"></div>
  </section>
</main>
<script>
let catalog = null;

const q = document.getElementById('q');

function el(tag, cls, text) {
  const node = document.createElement(tag);
  if (cls) node.className = cls;
  if (text !== undefined && text !== null) node.textContent = text;
  return node;
}

function matches(item) {
  const needle = q.value.trim().toLowerCase();
  if (!needle) return true;
  return JSON.stringify(item).toLowerCase().includes(needle);
}

function renderFeatureViews(items) {
  const root = document.getElementById('fvs');
  root.replaceChildren();
  document.getElementById('fv-count').textContent = '(' + items.length + ')';
  if (!items.length) {
    root.append(el('p', 'empty', 'No feature views match.'));
    return;
  }
  for (const fv of items) {
    const card = el('div', 'card');
    card.append(el('h3', null, fv.name));
    card.append(el('p', null, 'Entities: ' + (fv.entities.join(', ') || 'none')));
    card.append(el('p', null, 'TTL: ' + (fv.ttl_days === null ? 'none' : fv.ttl_days + ' days')));
    card.append(el('p', null, 'Online: ' + (fv.online ? 'yes' : 'no')));
    if (fv.source) {
      card.append(el('p', null, 'Source: ' + fv.source.type + ' · ' + fv.source.path));
    }
    if (fv.features.length) {
      const table = el('table');
      const head = el('tr');
      head.append(el('th', null, 'Feature'), el('th', null, 'Type'));
      table.append(head);
      for (const feature of fv.features) {
        const row = el('tr');
        row.append(el('td', null, feature.name), el('td', null, feature.dtype));
        table.append(row);
      }
      card.append(table);
    }
    root.append(card);
  }
}

function renderEntities(items) {
  const root = document.getElementById('entities');
  root.replaceChildren();
  document.getElementById('entity-count').textContent = '(' + items.length + ')';
  if (!items.length) {
    root.append(el('p', 'empty', 'No entities match.'));
    return;
  }
  for (const entity of items) {
    const card = el('div', 'card');
    card.append(el('h3', null, entity.name));
    card.append(el('p', null, 'Join keys: ' + (entity.join_keys.join(', ') || 'none')));
    card.append(el('p', null, 'Value type: ' + (entity.value_type || 'unknown')));
    if (entity.description) card.append(el('p', null, entity.description));
    root.append(card);
  }
}

function renderSources(items) {
  const root = document.getElementById('sources');
  root.replaceChildren();
  document.getElementById('source-count').textContent = '(' + items.length + ')';
  if (!items.length) {
    root.append(el('p', 'empty', 'No data sources match.'));
    return;
  }
  for (const source of items) {
    const card = el('div', 'card');
    card.append(el('h3', null, source.name || source.type));
    card.append(el('p', null, 'Type: ' + source.type));
    if (source.path) card.append(el('p', null, 'Path: ' + source.path));
    if (source.timestamp_field) {
      card.append(el('p', null, 'Event timestamp: ' + source.timestamp_field));
    }
    root.append(card);
  }
}

function render() {
  if (!catalog) return;
  const needle = q.value.trim().toLowerCase();
  const keep = (item) => !needle || JSON.stringify(item).toLowerCase().includes(needle);
  renderFeatureViews(catalog.feature_views.filter(keep));
  renderEntities(catalog.entities.filter(keep));
  renderSources(catalog.data_sources.filter(keep));
}

async function load() {
  const meta = document.getElementById('meta');
  try {
    const response = await fetch('/api/catalog', { cache: 'no-store' });
    catalog = await response.json();
    if (catalog.error) {
      meta.textContent = 'Registry unavailable — ' + catalog.error;
    } else {
      meta.textContent = catalog.project + ' · ' + catalog.registry_object +
        ' · refreshed ' + catalog.generated_at;
    }
    render();
  } catch (error) {
    meta.textContent = 'Could not reach the catalog API: ' + error;
  }
}

q.addEventListener('input', render);
load();
setInterval(load, 60000);
</script>
</body>
</html>
"""
