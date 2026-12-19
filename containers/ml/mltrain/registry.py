"""Framework adapter registry."""

from __future__ import annotations

from importlib import import_module

from .adapters.base import BaseAdapter

_MODULES = {
    "lightgbm": "lightgbm",
    "xgboost": "xgboost",
    "sklearn": "sklearn",
}


def get_adapter(framework: str) -> BaseAdapter:
    """Return the adapter for a framework name."""
    try:
        module_name = _MODULES[framework]
    except KeyError as exc:
        supported = ", ".join(sorted(_MODULES))
        raise ValueError(
            f"Unsupported framework {framework!r}; supported: {supported}"
        ) from exc

    module = import_module(f"{__package__}.adapters.{module_name}")
    return module.Adapter()
