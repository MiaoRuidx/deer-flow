"""Tests for the durable multitask enqueue lifecycle."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.store.memory import InMemoryStore

from deerflow.config.app_config import AppConfig, reset_app_config, set_app_config
from deerflow.persistence.run import RunRepository
from deerflow.persistence.thread_meta.memory import MemoryThreadMetaStore
from deerflow.runtime import RunManager, RunStatus
from deerflow.runtime.runs.manager import CancelOutcome, ConflictError
from deerflow.runtime.runs.store.memory import MemoryRunStore
from deerflow.runtime.stream_bridge.memory import MemoryStreamBridge


def _timestamp(offset_seconds: int = 0) -> str:
    return (datetime.now(UTC) + timedelta(seconds=offset_seconds)).isoformat()


async def _make_repo(tmp_path) -> RunRepository:
    from deerflow.persistence.engine import get_session_factory, init_engine

    url = f"sqlite+aiosqlite:///{tmp_path / 'enqueue.db'}"
    await init_engine("sqlite", url=url, sqlite_dir=str(tmp_path))
    return RunRepository(get_session_factory())


async def _close_repo() -> None:
    from deerflow.persistence.engine import close_engine

    await close_engine()


@pytest.fixture
def _stub_app_config():
    set_app_config(
        AppConfig.model_validate(
            {
                "sandbox": {
                    "use": "deerflow.sandbox.local:LocalSandboxProvider",
                }
            }
        )
    )
    yield
    reset_app_config()


async def _append(
    store,
    run_id: str,
    *,
    thread_id: str = "thread-1",
    created_at: str | None = None,
) -> dict:
    row, claimed = await store.create_run_atomic(
        run_id,
        thread_id=thread_id,
        owner_worker_id="admission-worker",
        lease_expires_at=_timestamp(30),
        multitask_strategy="enqueue",
        launch_payload={"version": 1, "input": {"messages": []}},
        created_at=created_at or _timestamp(),
    )
    assert claimed == []
    return row


@pytest.mark.anyio
@pytest.mark.parametrize("store_factory", [MemoryRunStore])
async def test_enqueue_rows_are_fifo_and_only_head_can_be_claimed(store_factory):
    store = store_factory()
    first = await _append(store, "run-1", created_at="2026-01-01T00:00:00+00:00")
    second = await _append(store, "run-2", created_at="2026-01-01T00:00:01+00:00")

    assert first["status"] == "queued"
    assert second["status"] == "queued"
    assert first["owner_worker_id"] is None
    assert first["lease_expires_at"] is None

    claimed = await store.claim_next_queued(
        owner_worker_id="worker-a",
        lease_expires_at=_timestamp(30),
    )
    assert claimed is not None
    assert claimed["run_id"] == "run-1"
    assert claimed["status"] == "pending"
    assert claimed["owner_worker_id"] == "worker-a"

    # The second row stays blocked while the first row owns the active slot.
    assert (
        await store.claim_next_queued(
            owner_worker_id="worker-b",
            lease_expires_at=_timestamp(30),
        )
        is None
    )

    assert await store.update_status("run-1", "success") is True
    claimed = await store.claim_next_queued(
        owner_worker_id="worker-b",
        lease_expires_at=_timestamp(30),
    )
    assert claimed is not None
    assert claimed["run_id"] == "run-2"


@pytest.mark.anyio
async def test_memory_store_concurrent_claimers_cannot_advance_same_thread_twice():
    store = MemoryRunStore()
    await _append(store, "run-1", created_at="2026-01-01T00:00:00+00:00")
    await _append(store, "run-2", created_at="2026-01-01T00:00:01+00:00")

    claims = await asyncio.gather(
        store.claim_next_queued(
            owner_worker_id="worker-a",
            lease_expires_at=_timestamp(30),
        ),
        store.claim_next_queued(
            owner_worker_id="worker-b",
            lease_expires_at=_timestamp(30),
        ),
    )

    assert [claim["run_id"] for claim in claims if claim is not None] == ["run-1"]
    assert (await store.get("run-2"))["status"] == "queued"


@pytest.mark.anyio
async def test_memory_store_can_claim_idle_threads_independently():
    store = MemoryRunStore()
    await _append(store, "run-a", thread_id="thread-a")
    await _append(store, "run-b", thread_id="thread-b")

    first = await store.claim_next_queued(
        owner_worker_id="worker-a",
        lease_expires_at=_timestamp(30),
    )
    second = await store.claim_next_queued(
        owner_worker_id="worker-b",
        lease_expires_at=_timestamp(30),
    )

    assert {first["run_id"], second["run_id"]} == {"run-a", "run-b"}


@pytest.mark.anyio
async def test_reject_cannot_overtake_committed_queued_work():
    store = MemoryRunStore()
    await _append(store, "queued-run")

    with pytest.raises(ConflictError, match="queued"):
        await store.create_run_atomic(
            "reject-run",
            thread_id="thread-1",
            owner_worker_id="worker-a",
            lease_expires_at=_timestamp(30),
            multitask_strategy="reject",
        )


@pytest.mark.anyio
async def test_cancel_queued_is_conditional_and_idempotent():
    store = MemoryRunStore()
    await _append(store, "queued-run")

    assert await store.cancel_queued("queued-run") is True
    assert await store.cancel_queued("queued-run") is False
    assert (await store.get("queued-run"))["status"] == "interrupted"


@pytest.mark.anyio
async def test_sql_store_enqueue_claim_and_cancel(tmp_path):
    repo = await _make_repo(tmp_path)
    try:
        first = await _append(repo, "run-1", created_at="2026-01-01T00:00:00+00:00")
        second = await _append(repo, "run-2", created_at="2026-01-01T00:00:01+00:00")

        assert first["status"] == "queued"
        assert second["status"] == "queued"
        assert first["launch_payload"] == {
            "version": 1,
            "input": {"messages": []},
        }

        claimed = await repo.claim_next_queued(
            owner_worker_id="worker-a",
            lease_expires_at=_timestamp(30),
        )
        assert claimed is not None
        assert claimed["run_id"] == "run-1"
        assert claimed["status"] == "pending"

        assert await repo.cancel_queued("run-2") is True
        assert (await repo.get("run-2"))["status"] == "interrupted"
    finally:
        await _close_repo()


@pytest.mark.anyio
async def test_manager_enqueue_returns_store_only_record_then_claims_it_locally():
    store = MemoryRunStore()
    manager = RunManager(store=store, worker_id="worker-a")

    queued = await manager.create_or_reject(
        "thread-1",
        multitask_strategy="enqueue",
        launch_payload={"version": 1},
    )

    assert queued.status == RunStatus.queued
    assert queued.store_only is True
    assert queued.owner_worker_id is None

    claimed = await manager.claim_next_queued()

    assert claimed is not None
    assert claimed.run_id == queued.run_id
    assert claimed.status == RunStatus.pending
    assert claimed.store_only is False
    assert claimed.owner_worker_id == "worker-a"
    assert await manager.get(claimed.run_id) is claimed


@pytest.mark.anyio
async def test_manager_cancel_queued_run_without_lease_takeover():
    store = MemoryRunStore()
    manager = RunManager(store=store)
    queued = await manager.create_or_reject(
        "thread-1",
        multitask_strategy="enqueue",
        launch_payload={"version": 1},
    )

    outcome = await manager.cancel(queued.run_id)

    assert outcome == CancelOutcome.cancelled
    assert (await store.get(queued.run_id))["status"] == "interrupted"


@pytest.mark.anyio
async def test_queue_dispatcher_starts_next_run_after_terminal_status():
    store = MemoryRunStore()
    manager = RunManager(store=store, worker_id="worker-a")
    launched: list[str] = []
    both_launched = asyncio.Event()

    async def launch(record):
        launched.append(record.run_id)
        if len(launched) == 2:
            both_launched.set()

    first = await manager.create_or_reject(
        "thread-1",
        multitask_strategy="enqueue",
        launch_payload={"version": 1},
    )
    second = await manager.create_or_reject(
        "thread-1",
        multitask_strategy="enqueue",
        launch_payload={"version": 1},
    )

    await manager.start_queue_dispatcher(launch, poll_interval=0.01)
    try:
        for _ in range(100):
            if launched:
                break
            await asyncio.sleep(0.01)
        assert launched == [first.run_id]

        await manager.set_status(first.run_id, RunStatus.success)
        await asyncio.wait_for(both_launched.wait(), timeout=1)
        assert launched == [first.run_id, second.run_id]
    finally:
        await manager.stop_queue_dispatcher()


@pytest.mark.anyio
async def test_queue_dispatcher_marks_launch_failure_and_advances_queue():
    store = MemoryRunStore()
    manager = RunManager(store=store, worker_id="worker-a")
    attempts: list[str] = []
    second_launched = asyncio.Event()

    async def launch(record):
        attempts.append(record.run_id)
        if len(attempts) == 1:
            raise RuntimeError("cannot build agent")
        second_launched.set()

    first = await manager.create_or_reject(
        "thread-1",
        multitask_strategy="enqueue",
        launch_payload={"version": 1},
    )
    second = await manager.create_or_reject(
        "thread-1",
        multitask_strategy="enqueue",
        launch_payload={"version": 1},
    )

    await manager.start_queue_dispatcher(launch, poll_interval=0.01)
    try:
        await asyncio.wait_for(second_launched.wait(), timeout=1)
    finally:
        await manager.stop_queue_dispatcher()

    assert attempts == [first.run_id, second.run_id]
    failed = await store.get(first.run_id)
    assert failed["status"] == "error"
    assert "cannot build agent" in failed["error"]


def _gateway_fixture():
    run_store = MemoryRunStore()
    run_manager = RunManager(store=run_store, worker_id="worker-a")
    thread_store = MemoryThreadMetaStore(InMemoryStore())
    state = SimpleNamespace(
        stream_bridge=MemoryStreamBridge(),
        run_manager=run_manager,
        checkpointer=InMemorySaver(),
        checkpoint_channel_mode="full",
        store=InMemoryStore(),
        run_event_store=None,
        run_events_config=None,
        thread_store=thread_store,
        scheduled_task_service=None,
    )
    app = SimpleNamespace(state=state)
    request = SimpleNamespace(
        headers={},
        cookies={},
        state=SimpleNamespace(auth_source="session", user=None),
        app=app,
    )
    body = SimpleNamespace(
        assistant_id="lead_agent",
        input={
            "messages": [
                {
                    "role": "human",
                    "content": "queued input",
                }
            ]
        },
        command=None,
        metadata={"source": "test"},
        config={"recursion_limit": 12},
        context={"thinking_enabled": True},
        checkpoint_id=None,
        checkpoint=None,
        on_disconnect="continue",
        multitask_strategy="enqueue",
        stream_mode=["values", "messages-tuple"],
        stream_subgraphs=True,
        interrupt_before=["tools"],
        interrupt_after=["model"],
    )
    return app, request, body, run_store, run_manager


@pytest.mark.anyio
async def test_gateway_enqueue_persists_replayable_launch_without_starting(
    _stub_app_config,
):
    from app.gateway.services import launch_queued_run, start_run

    app, request, body, run_store, run_manager = _gateway_fixture()
    fake_run_agent = AsyncMock()

    with (
        patch(
            "app.gateway.services.resolve_agent_factory",
            return_value=object(),
        ),
        patch(
            "app.gateway.services.run_agent",
            fake_run_agent,
        ),
    ):
        queued = await start_run(body, "thread-1", request)

        assert queued.status == RunStatus.queued
        assert queued.task is None
        fake_run_agent.assert_not_awaited()

        stored = await run_store.get(queued.run_id)
        assert stored["launch_payload"]["version"] == 1
        assert stored["launch_payload"]["input"] == body.input
        assert stored["launch_payload"]["stream_modes"] == [
            "values",
            "messages-tuple",
        ]
        assert stored["launch_payload"]["stream_subgraphs"] is True
        assert stored["launch_payload"]["on_disconnect"] == "continue"
        assert stored["launch_payload"]["config"]["recursion_limit"] == 12
        assert (
            stored["launch_payload"]["config"]["context"][
                "thinking_enabled"
            ]
            is True
        )

        claimed = await run_manager.claim_next_queued()
        assert claimed is not None
        await launch_queued_run(claimed, app=app)
        assert claimed.task is not None
        await claimed.task

    fake_run_agent.assert_awaited_once()
    call = fake_run_agent.await_args
    assert call.kwargs["record"] is claimed
    assert call.kwargs["graph_input"]["messages"][0].content == "queued input"
    assert call.kwargs["config"]["recursion_limit"] == 12
    assert call.kwargs["stream_modes"] == ["values", "messages-tuple"]
    assert call.kwargs["stream_subgraphs"] is True
    assert call.kwargs["interrupt_before"] == ["tools"]
    assert call.kwargs["interrupt_after"] == ["model"]
    assert claimed.on_disconnect.value == "continue"


@pytest.mark.anyio
async def test_gateway_enqueue_rejects_request_scoped_secrets_before_admission(
    _stub_app_config,
):
    from fastapi import HTTPException

    from app.gateway.services import start_run

    _app, request, body, run_store, _run_manager = _gateway_fixture()
    body.config = {
        "context": {
            "secrets": {
                "API_TOKEN": "do-not-persist",
            }
        }
    }

    with pytest.raises(
        HTTPException,
        match="request-scoped secrets",
    ) as exc_info:
        await start_run(body, "thread-1", request)

    assert exc_info.value.status_code == 400
    assert await run_store.list_by_thread("thread-1") == []


def test_multi_worker_enqueue_requires_cross_process_stream_bridge(
    monkeypatch,
):
    from fastapi import HTTPException

    from app.gateway.services import validate_enqueue_stream_bridge

    monkeypatch.setenv("GATEWAY_WORKERS", "2")

    with pytest.raises(
        HTTPException,
        match="Redis stream bridge",
    ) as exc_info:
        validate_enqueue_stream_bridge(
            SimpleNamespace(supports_cross_process=False)
        )

    assert exc_info.value.status_code == 503


def test_single_worker_enqueue_accepts_memory_stream_bridge(monkeypatch):
    from app.gateway.services import validate_enqueue_stream_bridge

    monkeypatch.setenv("GATEWAY_WORKERS", "1")

    validate_enqueue_stream_bridge(
        SimpleNamespace(supports_cross_process=False)
    )
