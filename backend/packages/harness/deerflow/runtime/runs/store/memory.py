"""In-memory RunStore. Used when database.backend=memory (default) and in tests.

Equivalent to the original RunManager._runs dict behavior.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

from deerflow.runtime.runs.store.base import RunStore


class MemoryRunStore(RunStore):
    def __init__(self) -> None:
        self._runs: dict[str, dict[str, Any]] = {}
        self._atomic_lock = asyncio.Lock()
        # Secondary index: thread_id -> insertion-ordered run_id set (a dict is
        # used as an ordered set), maintained in lockstep with ``_runs`` so
        # per-thread queries avoid O(total in-memory runs) full scans. Mirrors
        # the index ``RunManager`` keeps over its own in-memory records.
        self._runs_by_thread: dict[str, dict[str, None]] = {}

    def _index_run(self, run_id: str, thread_id: str) -> None:
        """Register *run_id* under *thread_id* in the secondary index."""
        self._runs_by_thread.setdefault(thread_id, {})[run_id] = None

    def _unindex_run(self, run_id: str, thread_id: str) -> None:
        """Drop *run_id* from the *thread_id* bucket, removing the bucket when empty."""
        bucket = self._runs_by_thread.get(thread_id)
        if bucket is not None:
            bucket.pop(run_id, None)
            if not bucket:
                self._runs_by_thread.pop(thread_id, None)

    async def put(
        self,
        run_id,
        *,
        thread_id,
        assistant_id=None,
        user_id=None,
        model_name=None,
        status="pending",
        multitask_strategy="reject",
        metadata=None,
        kwargs=None,
        launch_payload=None,
        error=None,
        stop_reason=None,
        created_at=None,
        owner_worker_id=None,
        lease_expires_at=None,
    ):
        now = datetime.now(UTC).isoformat()
        self._runs[run_id] = {
            "run_id": run_id,
            "thread_id": thread_id,
            "assistant_id": assistant_id,
            "user_id": user_id,
            "model_name": model_name,
            "status": status,
            "multitask_strategy": multitask_strategy,
            "metadata": metadata or {},
            "kwargs": kwargs or {},
            "launch_payload": launch_payload,
            "error": error,
            "stop_reason": stop_reason,
            "created_at": created_at or now,
            "updated_at": now,
            "owner_worker_id": owner_worker_id,
            "lease_expires_at": lease_expires_at,
        }
        self._index_run(run_id, thread_id)

    async def get(self, run_id, *, user_id=None):
        run = self._runs.get(run_id)
        if run is None:
            return None
        if user_id is not None and run.get("user_id") != user_id:
            return None
        return run

    async def list_by_thread(self, thread_id, *, user_id=None, limit=100):
        # Use the thread index for an O(runs-in-thread) lookup instead of
        # scanning every run. ``self._runs.get`` is defense-in-depth: it drops a
        # stale id still in the index but already gone from ``_runs``.
        run_ids = self._runs_by_thread.get(thread_id)
        if not run_ids:
            return []
        results = [run for run_id in run_ids if (run := self._runs.get(run_id)) is not None and (user_id is None or run.get("user_id") == user_id)]
        results.sort(key=lambda r: r["created_at"], reverse=True)
        return results[:limit]

    async def list_successful_regenerate_sources(self, thread_id, *, user_id=None):
        run_ids = self._runs_by_thread.get(thread_id) or ()
        sources: set[str] = set()
        for run_id in run_ids:
            run = self._runs.get(run_id)
            if run is None or run.get("status") != "success":
                continue
            if user_id is not None and run.get("user_id") != user_id:
                continue
            source = (run.get("metadata") or {}).get("regenerate_from_run_id")
            if isinstance(source, str) and source:
                sources.add(source)
        return sources

    async def get_many_by_thread(self, thread_id, run_ids, *, user_id=None):
        thread_run_ids = self._runs_by_thread.get(thread_id) or ()
        return {run_id: run for run_id in thread_run_ids if run_id in run_ids and (run := self._runs.get(run_id)) is not None and (user_id is None or run.get("user_id") == user_id)}

    async def update_status(self, run_id, status, *, error=None, stop_reason=None):
        run = self._runs.get(run_id)
        if run is None:
            return False
        # Guard: only transition rows that are still active. ``interrupted``
        # is included for the rollback path (``interrupted → error`` finalize).
        if run["status"] not in ("pending", "running", "interrupted"):
            return False
        run["status"] = status
        if error is not None:
            run["error"] = error
        if stop_reason is not None:
            run["stop_reason"] = stop_reason
        run["updated_at"] = datetime.now(UTC).isoformat()
        return True

    async def update_model_name(self, run_id, model_name):
        if run_id in self._runs:
            self._runs[run_id]["model_name"] = model_name
            self._runs[run_id]["updated_at"] = datetime.now(UTC).isoformat()

    async def delete(self, run_id):
        run = self._runs.pop(run_id, None)
        if run is not None:
            self._unindex_run(run_id, run["thread_id"])

    async def update_run_completion(self, run_id, *, status, **kwargs):
        if run_id in self._runs:
            self._runs[run_id]["status"] = status
            for key, value in kwargs.items():
                if value is not None:
                    self._runs[run_id][key] = value
            self._runs[run_id]["updated_at"] = datetime.now(UTC).isoformat()
            return True
        return False

    async def update_run_progress(self, run_id, **kwargs):
        if run_id in self._runs and self._runs[run_id].get("status") == "running":
            for key, value in kwargs.items():
                if value is not None:
                    self._runs[run_id][key] = value
            self._runs[run_id]["updated_at"] = datetime.now(UTC).isoformat()

    async def list_pending(self, *, before=None):
        now = before or datetime.now(UTC).isoformat()
        results = [r for r in self._runs.values() if r["status"] == "pending" and r["created_at"] <= now]
        results.sort(key=lambda r: r["created_at"])
        return results

    async def list_inflight(self, *, before=None):
        now = before or datetime.now(UTC).isoformat()
        results = [r for r in self._runs.values() if r["status"] in ("pending", "running") and r["created_at"] <= now]
        results.sort(key=lambda r: r["created_at"])
        return results

    async def aggregate_tokens_by_thread(self, thread_id: str, *, include_active: bool = False) -> dict[str, Any]:
        statuses = ("success", "error", "running") if include_active else ("success", "error")
        # Use the thread index for an O(runs-in-thread) lookup instead of
        # scanning every run in the process (mirrors ``list_by_thread``).
        run_ids = self._runs_by_thread.get(thread_id) or ()
        completed = [run for run_id in run_ids if (run := self._runs.get(run_id)) is not None and run.get("status") in statuses]
        by_model: dict[str, dict] = {}
        for r in completed:
            usage_by_model = r.get("token_usage_by_model") or {}
            if usage_by_model:
                for model, usage in usage_by_model.items():
                    entry = by_model.setdefault(model, {"tokens": 0, "runs": 0})
                    entry["tokens"] += usage.get("total_tokens", 0)
                    entry["runs"] += 1
            else:
                # Fallback for rows written before per-model accounting landed:
                # attribute the whole run to its single ``model_name``. Keeps
                # the legacy lead-only behavior for old data instead of
                # silently dropping it.
                model = r.get("model_name") or "unknown"
                entry = by_model.setdefault(model, {"tokens": 0, "runs": 0})
                entry["tokens"] += r.get("total_tokens", 0)
                entry["runs"] += 1
        return {
            "total_tokens": sum(r.get("total_tokens", 0) for r in completed),
            "total_input_tokens": sum(r.get("total_input_tokens", 0) for r in completed),
            "total_output_tokens": sum(r.get("total_output_tokens", 0) for r in completed),
            "total_runs": len(completed),
            "by_model": by_model,
            "by_caller": {
                "lead_agent": sum(r.get("lead_agent_tokens", 0) for r in completed),
                "subagent": sum(r.get("subagent_tokens", 0) for r in completed),
                "middleware": sum(r.get("middleware_tokens", 0) for r in completed),
            },
        }

    # ------------------------------------------------------------------
    # Multi-worker run ownership methods
    # ------------------------------------------------------------------

    async def update_lease(
        self,
        run_id: str,
        *,
        owner_worker_id: str,
        lease_expires_at: str,
    ) -> bool:
        run = self._runs.get(run_id)
        if run is None:
            return False
        if run["status"] not in ("pending", "running"):
            return False
        if run.get("owner_worker_id") != owner_worker_id:
            return False
        run["owner_worker_id"] = owner_worker_id
        run["lease_expires_at"] = lease_expires_at
        run["updated_at"] = datetime.now(UTC).isoformat()
        return True

    async def claim_for_takeover(
        self,
        run_id: str,
        *,
        grace_seconds: int,
        error: str,
    ) -> bool:
        from deerflow.utils.time import is_lease_expired

        run = self._runs.get(run_id)
        if run is None:
            return False
        if run["status"] not in ("pending", "running"):
            return False
        lease = run.get("lease_expires_at")
        if not is_lease_expired(lease, grace_seconds=grace_seconds):
            return False
        run["status"] = "error"
        run["error"] = error
        run["updated_at"] = datetime.now(UTC).isoformat()
        return True

    async def list_inflight_with_expired_lease(
        self,
        *,
        before: str | None = None,
        grace_seconds: int = 10,
    ) -> list[dict[str, Any]]:
        now_dt = datetime.fromisoformat(before) if before else datetime.now(UTC)
        cutoff = datetime.now(UTC) - timedelta(seconds=grace_seconds)
        results = []
        for r in self._runs.values():
            if r["status"] not in ("pending", "running"):
                continue
            created_at = r.get("created_at", "")
            if not created_at:
                continue
            try:
                created_dt = datetime.fromisoformat(created_at)
            except (ValueError, TypeError):
                continue
            if created_dt > now_dt:
                continue
            lease = r.get("lease_expires_at")
            if lease is None:
                # Pre-ownership rows: no lease means orphaned
                results.append(r)
            else:
                try:
                    lease_dt = datetime.fromisoformat(lease)
                    # Treat naive values as UTC — same convention as
                    # ``coerce_iso`` in the SQL store, so the comparison
                    # against the aware ``cutoff`` does not raise
                    # ``TypeError`` when heartbeat is enabled on SQLite
                    # (which drops tzinfo on read).
                    if lease_dt.tzinfo is None:
                        lease_dt = lease_dt.replace(tzinfo=UTC)
                    if lease_dt < cutoff:
                        results.append(r)
                except (ValueError, TypeError):
                    results.append(r)
        results.sort(key=lambda r: r["created_at"])
        return results

    async def create_run_atomic(
        self,
        run_id: str,
        *,
        thread_id: str,
        owner_worker_id: str,
        lease_expires_at: str | None,
        multitask_strategy: str = "reject",
        assistant_id: str | None = None,
        user_id: str | None = None,
        model_name: str | None = None,
        metadata: dict[str, Any] | None = None,
        kwargs: dict[str, Any] | None = None,
        launch_payload: dict[str, Any] | None = None,
        created_at: str | None = None,
        grace_seconds: int = 10,
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        from deerflow.runtime.runs.manager import ConflictError

        async with self._atomic_lock:
            now = datetime.now(UTC).isoformat()
            cutoff = datetime.now(UTC) - timedelta(seconds=grace_seconds)

            if multitask_strategy == "reject":
                for existing in self._runs.values():
                    if existing["thread_id"] != thread_id:
                        continue
                    if existing["status"] in ("pending", "running"):
                        raise ConflictError(f"Thread {thread_id} already has an active run")
                    if existing["status"] == "queued":
                        raise ConflictError(f"Thread {thread_id} already has queued work")

            # Two-pass so this mirrors the SQL transaction: a live peer-owned
            # candidate rejects the whole operation before any row is mutated.
            claimed: list[dict[str, Any]] = []
            if multitask_strategy in ("interrupt", "rollback"):
                candidates: list[dict[str, Any]] = []
                for existing in self._runs.values():
                    if existing["thread_id"] != thread_id:
                        continue
                    if existing["status"] not in ("pending", "running"):
                        continue
                    existing_lease = existing.get("lease_expires_at")
                    if existing_lease is not None:
                        try:
                            lease_dt = datetime.fromisoformat(existing_lease)
                            if lease_dt.tzinfo is None:
                                lease_dt = lease_dt.replace(tzinfo=UTC)
                            if lease_dt >= cutoff and existing.get("owner_worker_id") != owner_worker_id:
                                raise ConflictError(f"Thread {thread_id} already has an active run owned by another worker")
                        except (ValueError, TypeError):
                            pass
                    candidates.append(existing)
                for existing in candidates:
                    existing["status"] = "interrupted"
                    existing["error"] = "Cancelled by newer run"
                    existing["owner_worker_id"] = owner_worker_id
                    existing["updated_at"] = now
                    claimed.append(existing)

            queued = multitask_strategy == "enqueue"
            new_row = {
                "run_id": run_id,
                "thread_id": thread_id,
                "assistant_id": assistant_id,
                "user_id": user_id,
                "model_name": model_name,
                "status": "queued" if queued else "pending",
                "multitask_strategy": multitask_strategy,
                "metadata": metadata or {},
                "kwargs": kwargs or {},
                "launch_payload": launch_payload,
                "error": None,
                "owner_worker_id": None if queued else owner_worker_id,
                "lease_expires_at": None if queued else lease_expires_at,
                "created_at": created_at or now,
                "updated_at": now,
            }
            self._runs[run_id] = new_row
            self._index_run(run_id, thread_id)
            return new_row, claimed

    async def claim_next_queued(
        self,
        *,
        owner_worker_id: str,
        lease_expires_at: str | None,
    ) -> dict[str, Any] | None:
        async with self._atomic_lock:
            active_threads = {
                row["thread_id"]
                for row in self._runs.values()
                if row["status"] in ("pending", "running")
            }
            queued_rows = sorted(
                (row for row in self._runs.values() if row["status"] == "queued"),
                key=lambda row: (row["created_at"], row["run_id"]),
            )
            for row in queued_rows:
                if row["thread_id"] in active_threads:
                    continue
                row["status"] = "pending"
                row["owner_worker_id"] = owner_worker_id
                row["lease_expires_at"] = lease_expires_at
                row["updated_at"] = datetime.now(UTC).isoformat()
                return row
            return None

    async def cancel_queued(self, run_id: str) -> bool:
        async with self._atomic_lock:
            row = self._runs.get(run_id)
            if row is None or row["status"] != "queued":
                return False
            row["status"] = "interrupted"
            row["error"] = "Cancelled while queued"
            row["updated_at"] = datetime.now(UTC).isoformat()
            return True
