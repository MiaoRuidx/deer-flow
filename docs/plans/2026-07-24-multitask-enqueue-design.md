# Multitask Enqueue Design

## Goal

Implement the already-advertised `multitask_strategy="enqueue"` behavior for
Gateway runs. A new run for a busy conversation thread must be persisted,
reported as `queued`, and started automatically after every older queued run
for that thread has reached a terminal state.

The implementation must work with one Gateway worker, multiple Gateway
workers, and Gateway restarts. It must reuse the existing `RunManager`,
`RunStore`, `run_agent()`, lease, and stream bridge lifecycle.

## Non-goals

- No frontend composer or queue-management UI in this change.
- No arbitrary priority, queue reordering, queue length limit, or retry policy.
- No exactly-once guarantee across a process crash between database claim and
  task creation. Such a run follows the existing pending-run orphan policy and
  becomes `error`; later queued runs continue after reconciliation.
- No support for persisting request-scoped runtime secrets. An enqueue request
  that needs a non-persistable runtime secret is rejected before creating a
  queue row.

## Chosen Approach

Reuse the `runs` table as the durable queue:

- Add `RunStatus.queued`.
- Add an internal `launch_payload_json` column. It stores the versioned,
  secret-redacted arguments required to launch the run later on any Gateway
  worker. It is not included in public run responses.
- `multitask_strategy="enqueue"` always inserts a `queued` row, including when
  the thread is currently idle. A dispatcher normally claims it immediately.
  This removes a race-prone "check idle, then decide queued or pending" branch
  from request admission.
- Preserve the existing partial unique index over `pending` and `running`.
  Queued rows do not consume the active-run slot.

This is preferable to an in-process `asyncio.Queue`, which loses work on
restart and cannot coordinate workers, and to a separate queue table, which
would duplicate run identity, request, ownership, and lifecycle data.

## State Machine

The enqueue-specific path is:

```text
queued -> pending -> running -> success
                         |       error
                         |       timeout
                         +-----> interrupted

queued ------------------------> interrupted
```

Only the dispatcher can promote `queued` to `pending`. Cancellation can
atomically transition `queued` to `interrupted`. Existing terminal states stay
terminal.

An enqueue run remains ordered by `(created_at, run_id)`. A row is eligible
only when:

1. no `pending` or `running` row exists for its thread; and
2. no older `queued` row exists for its thread.

The SQL store selects one globally oldest eligible row with
`FOR UPDATE SKIP LOCKED`, then updates it to `pending`, assigns the claiming
worker and lease, and commits in one transaction. The "no older queued row"
predicate prevents a second worker from skipping a locked queue head and
claiming the next row from the same thread. The active-run unique index remains
the final race guard against a concurrent non-enqueue admission.

The memory store performs the same decision under its own async lock.

## Admission and Mixed Strategies

- `enqueue`: append to the durable FIFO queue.
- `reject`: reject when the thread has either an active run or queued work.
  A committed queued message therefore cannot be overtaken by a later reject.
- `interrupt` and `rollback`: retain their priority semantics. They may replace
  the active run and execute before queued work; existing queued rows remain in
  FIFO order and resume afterward.

Concurrent transactions can be ordered by whichever admission commits first.
The system guarantees no duplicate active run and no loss of a committed
queued run, rather than imposing a total order across requests that were
concurrent at the database boundary.

## Persisted Launch Payload

`start_run()` prepares and validates the launch before admission:

- normalized graph input or resume command;
- checkpoint-adjusted LangGraph config;
- authenticated user and trusted internal context;
- stream modes and subgraph flag;
- interrupt-before and interrupt-after settings.

The live immediate-run path keeps its in-memory values. The enqueue path stores
a JSON-safe, versioned, secret-redacted representation in
`launch_payload_json`. The dispatcher reconstructs the launch from this
payload and uses the same task creation helper as an immediate run.

The public `kwargs` field remains unchanged for API compatibility.
`launch_payload_json` is internal storage and is never serialized by
`RunResponse`.

## Dispatcher

Each Gateway worker starts a queue dispatcher after startup orphan
reconciliation and lease heartbeat initialization. The dispatcher:

1. waits for a local wake-up or a short poll timeout;
2. atomically claims one eligible queued row from the shared store;
3. registers the claimed record as a local, worker-owned pending run;
4. invokes an app-layer launch callback;
5. repeats until no eligible row remains.

Local admission and terminal status changes wake the dispatcher immediately.
Polling detects completion and queue admission performed by other workers.

Queued rows are not retained in the accepting worker's in-memory RunManager
cache. This prevents stale `queued` responses after another worker claims and
executes the run. The accepting `/stream` or `/wait` request can still consume
events by run ID through the stream bridge.

On shutdown, the dispatcher stops before active tasks are drained. Unclaimed
rows remain `queued` for another worker or the next process start.

## Streaming and Cancellation

- Background create returns the run with `status="queued"` immediately.
- `/stream` remains connected and emits normal SSE heartbeats until execution
  starts.
- `/wait` waits for the same eventual end marker as an immediate run.
- Disconnect with `on_disconnect="cancel"` atomically cancels a still-queued
  row and publishes the stream end marker.
- Explicit cancel supports queued rows without lease takeover because queued
  work has no executing owner.

When `GATEWAY_WORKERS > 1`, enqueue requires a cross-process stream bridge
(Redis). Without it, the worker that accepted the HTTP stream could differ
from the worker that executes the run, and the client would never receive
events. The request fails clearly before queue admission when this deployment
requirement is not met.

## Failure Handling

- Invalid or unsupported launch payload: mark the claimed run `error`, publish
  an error event and end marker, then continue draining the thread queue.
- Task creation failure: same behavior as invalid payload.
- Worker crash after claim: the row is `pending` with a lease. Existing orphan
  reconciliation marks it `error` after lease expiry; the dispatcher can then
  claim the next queued row.
- Store/claim transient failure: use the existing bounded store retry policy
  and retry on the next dispatcher poll.
- Concurrent claimers: only one transaction can promote a queue head.
- Cancel-versus-claim race: either cancel changes `queued` to `interrupted`, or
  claim changes it to `pending`; the loser observes zero affected rows and
  follows the resulting state.

## Schema and Documentation

Add an Alembic revision for `runs.launch_payload_json`. No migration is needed
for `queued` because `runs.status` is a string column, not a database enum.
Update the ORM status comment, backend architecture guide, and user-facing API
documentation.

## Test Plan

Store tests:

- enqueue inserts multiple queued rows for one thread;
- claim promotes FIFO head only when no active run exists;
- two claimers cannot promote two rows from one thread;
- different idle threads can be claimed independently;
- queued cancellation is conditional and idempotent;
- reject sees committed queued work as a conflict;
- SQL and memory stores have matching behavior.

RunManager tests:

- enqueue returns a store-only queued record;
- claimed rows become local pending records with worker ownership;
- terminal changes wake the dispatcher;
- queued cancellation works locally and after hydration;
- dispatcher launch failure errors the row and advances the queue.

Gateway tests:

- background, stream, and wait endpoints accept enqueue;
- stream waits across queue delay and receives the eventual end marker;
- persisted launch payload reconstructs input, config, and stream options;
- public responses do not expose the internal launch payload;
- multi-worker enqueue rejects a process-local stream bridge;
- shutdown leaves unclaimed queued rows durable.

Run focused tests first, then the complete backend test suite and Ruff format
and lint checks.
