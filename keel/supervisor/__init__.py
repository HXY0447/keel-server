"""Master-side supervision.

The package is intentionally import-light: ``keel.supervisor.arbiter`` pulls in
``selectors``, ``signal`` and socket plumbing, and it must never be imported by
a worker (workers do not need - and must not run - a supervisor).
"""

from keel.supervisor.worker_table import WorkerHandle, WorkerState, WorkerTable

__all__ = ["WorkerHandle", "WorkerState", "WorkerTable"]
