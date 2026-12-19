"""Write the model manifest and upload artifacts to S3."""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from typing import Any
from urllib.parse import urlparse


def write_json(path: str | Path, payload: dict[str, Any]) -> None:
    Path(path).write_text(
        json.dumps(payload, indent=2, sort_keys=True, default=str),
        encoding="utf-8",
    )


def write_model_card(
    directory: str | Path,
    manifest: dict[str, Any],
) -> None:
    metrics = manifest.get("metrics") or {}
    metric_lines = "\n".join(
        f"- `{name}`: {value}" for name, value in sorted(metrics.items())
    )
    Path(directory, "model_card.md").write_text(
        "\n".join(
            [
                f"# {manifest['job']}",
                "",
                f"- Framework: `{manifest['framework']}`",
                f"- Framework version: `{manifest['framework_version']}`",
                f"- Task: `{manifest['task']}`",
                f"- Run: `{manifest['run_id']}`",
                "",
                "## Metrics",
                "",
                metric_lines or "No metrics recorded.",
                "",
            ]
        ),
        encoding="utf-8",
    )


def _parse_s3_uri(uri: str) -> tuple[str, str]:
    parsed = urlparse(uri)
    if parsed.scheme != "s3" or not parsed.netloc:
        raise ValueError(f"Expected an s3:// URI, got {uri!r}")
    return parsed.netloc, parsed.path.lstrip("/")


def upload_directory(directory: str | Path, uri: str) -> int:
    """Upload every file in a directory to s3://<bucket>/<prefix>."""
    root = Path(directory)

    if not uri.startswith("s3://"):
        destination = Path(uri[7:] if uri.startswith("file://") else uri)
        shutil.copytree(root, destination, dirs_exist_ok=True)
        return sum(1 for path in root.rglob("*") if path.is_file())

    import boto3

    bucket, prefix = _parse_s3_uri(uri)
    client = boto3.client("s3", region_name=os.getenv("AWS_REGION", "us-east-2"))
    uploaded = 0
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        key = f"{prefix}/{path.relative_to(root).as_posix()}".strip("/")
        client.upload_file(str(path), bucket, key)
        uploaded += 1
    return uploaded
