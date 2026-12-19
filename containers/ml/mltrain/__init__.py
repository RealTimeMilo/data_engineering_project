"""Framework-agnostic training package for the Instacart ML pipeline."""

__all__ = ["run_job"]


def __getattr__(name: str):
    if name == "run_job":
        from .runner import run_job

        return run_job
    raise AttributeError(name)
