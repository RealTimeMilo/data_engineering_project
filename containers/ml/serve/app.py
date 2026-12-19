"""Backward-compatible entrypoint for the inference container.

The serving implementation now lives in two modules:

* ``worker.py`` owns model loading, Feast feature retrieval, and inference.
* ``proxy.py`` owns public routing and model-version experiments.

``app:app`` remains the worker so an existing ``uvicorn app:app`` command keeps
working. In the platform deployment the ALB points at ``proxy:app`` and the
worker runs on an internal port.
"""

from worker import app

__all__ = ["app"]
