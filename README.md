# pgsieve

A local-first sync backend with **permission-scoped subscriptions**, built on
Postgres logical replication. Clients subscribe as a user and receive an
initial snapshot plus a live stream of row changes — containing **only rows
that user is allowed to see**, with permission changes enforced *in the
replication path itself*.

This is the query-subscription problem that ElectricSQL, Rocicorp Zero, and
PowerSync are racing to solve: serving partial database replicas to many
clients, keeping them live from a change stream, and never leaking a row.

## Why this is hard

Scoping the initial snapshot is easy — it's a SQL join. The hard parts are all
in the *live* path:

1. **Visibility transitions.** A write to `project_members` doesn't change any
   row a client can see — it changes *which rows* the client can see. A grant
   must synthesize inserts for the project and every task under it; a revoke
   must synthesize deletes. A task `UPDATE` that moves it between projects is
   an insert for one audience and a delete for another.
2. **Revocation races.** A revoke committed while writes to the same project
   are in flight must not let a single post-revocation row slip through.
3. **Snapshot/stream consistency.** Initial snapshots and grant-time fetches
   query the database at "now", while the engine is at an older stream
   position. Naive joins here cause both leaks and lost rows.
4. **Fan-out.** One write to a popular row may need to reach thousands of
   subscribers without adding seconds of latency.

## How pgsieve solves it

```
Postgres ──logical replication (pgoutput)──▶ consumer ──ordered changes──▶ engine ──▶ SSE subscribers
   ▲                                                                        │
   └──────────────── snapshot queries (move-ins, subscribes) ◀──────────────┘
```

- **One serialized matcher.** A single goroutine owns the membership index and
  all subscriber shapes, and processes replication changes and subscribe
  commands as points on one total order. Permission changes and data changes
  *cannot* race inside the engine, because they are ordered by the WAL itself.
  Every emitted upsert is authorized by the index at that exact stream
  position — checked explicitly, with a counter that must stay zero.
- **Exported-snapshot seeding.** The replication slot is created with
  `EXPORT_SNAPSHOT`; the membership index is read under that snapshot, so the
  index and the stream start are exactly aligned — no missed or double-counted
  membership change.
- **Snapshot + stream join by idempotence.** Grant-time fetches and subscribe
  snapshots see a database state at or ahead of the engine's position. Changes
  committed in that window get applied twice — once from the query, once from
  the stream — which is safe because upserts are idempotent by key and removes
  of absent keys are no-ops. Nothing can be missed: the query result is always
  a superset of the stream position.
- **Shape tracking.** The engine tracks the exact set of rows each subscriber
  holds (`table → pk → scope`), so a revoke emits precise synthetic deletes
  and a row deletion is only sent to subscribers who actually have the row.
- **Natural batching.** Each subscriber has a pending buffer; the SSE writer
  drains *everything accumulated* per flush. Under load, batches grow
  automatically; when idle, events flush immediately — no batching timer, no
  idle latency tax.

Ordering guarantees clients can rely on: a scope's row always arrives before
its children (grant/snapshot), children are removed before the scope row
(revoke), and a task upsert is never delivered while its project is invisible.

## Results

Apple M-series laptop, scratch Postgres 16 (`fsync=off`, `synchronous_commit=on`),
everything over real HTTP/SSE on loopback. Latency is end-to-end: writer's
`INSERT` call to subscriber's receipt.

**Fan-out: one write delivered to N subscribers, all watching one project**
(100 writes at 20 ms spacing per run):

| subscribers | p50 | p90 | p99 | max | deliveries/s |
|---:|---:|---:|---:|---:|---:|
| 100 | 1.61 ms | 2.36 ms | 3.38 ms | 4.40 ms | 4.7k |
| 500 | 3.72 ms | 5.50 ms | 7.73 ms | 13.6 ms | 23.6k |
| 1,000 | 6.45 ms | 9.72 ms | 12.96 ms | 20.1 ms | 48.0k |
| 2,500 | 28.5 ms | 37.7 ms | 51.3 ms | 75.3 ms | 74.9k |
| 5,000 | 94.9 ms | 216.2 ms | 679.4 ms | 968.9 ms | 63.5k |

![fan-out latency curves](results/fanout.png)

Delivery throughput peaks around 75k events/s at 2,500 subscribers; at 5,000
the single laptop is saturated (500k deliveries per run) and tail latency
grows — the honest knee of the curve.

**Sharded: 1,000 users, each watching their own project** (fan-out of 1 per
write, 5,000 sequential writes): p50 **1.31 ms**, p99 62.7 ms end-to-end.

**Leak suite** ([results/leak_suite.txt](results/leak_suite.txt)): 19 tests,
all passing under `-race`, including:

- **Revocation-race hammer**: 30 grant/revoke cycles while writers
  continuously insert/update tasks in the contested project — 13,028 delivered
  events, **zero** task upserts while the project was invisible, and final
  client state exactly equal to the SQL ground truth.
- **Post-revocation quiescence**: writes to a revoked project produce zero
  events at the revoked client.
- **Subscribe mid-storm**: a client connecting during a 3-writer insert storm
  converges to exactly the SQL-visible row set.
- Transition correctness for grant, revoke, membership *update*, row moves
  between scopes, and project-delete cascades in both replication orders.
- The engine's authorization backstop (`unauthorized_drops`) stayed at zero
  through the entire leak suite. In the fan-out benchmark it fired 5-2,354
  times per run at 500+ subscribers (see `results/fanout.json`): clients
  connect while membership grants are still in flight in the WAL, the
  subscribe-time SQL join sees rows the stream-position index has not
  authorized yet, and the engine suppresses them — the rows are re-delivered
  by the move-in when the grant arrives. That is the backstop doing exactly
  its job, and it is why connect-time races cannot leak.

## Run it

Needs Go and local Postgres binaries (`initdb` on PATH, Homebrew, or apt —
tests boot their own scratch cluster with `wal_level=logical`; no Docker).

```sh
go test -race ./...        # unit + leak suite (hermetic, ~30 s)
go run ./cmd/bench         # fan-out + sharded benchmarks -> results/
```

Standalone server against your own Postgres (needs `wal_level=logical` and the
demo schema from `internal/pgtest/schema.go`):

```sh
go run ./cmd/pgsieve -dsn 'postgres://...' &
curl -N 'http://127.0.0.1:8080/sync?user=alice'   # SSE: snapshot, ready, live events
curl 'http://127.0.0.1:8080/stats'
```

## Design notes

- The scope model is config-driven (`engine.Config`): a membership table
  (scope, member) plus resource tables, each with a PK column and a
  scope-owning column. The demo domain — users see the projects they are
  members of and those projects' tasks — is the schema Electric and Zero use
  in their own docs.
- Tables use `REPLICA IDENTITY FULL` so updates/deletes carry the old row;
  that is what makes scope-move detection possible without extra lookups.
- The engine performs move-in fetches inline in the matcher loop. That is a
  deliberate simplicity/correctness trade: the stream pauses a millisecond or
  two per grant, and in exchange the no-race argument is airtight.

## Limitations (honest)

- **Temporary replication slot**: a restart resyncs from scratch. Production
  would use a persistent slot, confirmed-flush LSN management, and client
  resume tokens.
- Single-process, single matcher goroutine. The saturation point above *is*
  the single-core matcher + SSE encoding ceiling; sharding scopes across
  matcher instances is the obvious next step and the architecture allows it
  (scopes are independent).
- Two-level scope hierarchy (scope → children). Deeper query shapes
  ("my orgs → their projects → their tasks") need recursive scope compilation.
- No slow-consumer eviction: a stalled subscriber's buffer grows unbounded.
- Loopback benchmarks measure the sync engine, not the network.
- One benchmark caveat: writer and subscribers share a clock (same process),
  so latency numbers have no cross-host clock skew, but also include client-
  side JSON decode time.

## Layout

```
internal/repl/     logical replication consumer (pgoutput -> ordered changes)
internal/engine/   membership index, serialized matcher, shapes, fan-out
internal/server/   SSE endpoint + pipeline wiring
internal/client/   sync client used by tests and benchmarks
internal/pgtest/   hermetic scratch-Postgres harness (initdb per run)
e2e/               the leak suite
cmd/pgsieve/       standalone server
cmd/bench/         fan-out + sharded load harness
results/           committed benchmark evidence
```
