# Plan 6: Add Opt-In Compio Same-Shard Splice Reads

## Status

**Draft — plan and design review first. No Plan 6 production behavior is enabled yet.**

The first implementation task is configuration only:

```toml
compio_splice_read = false
```

The switch must be off by default, opt-in, and behaviorally inert until the splice implementation and safety tests land.

## Objective

Evaluate a Linux Compio same-shard zero-copy response path for eligible local-file reads:

```text
current:
  local file --io_uring READ--> reusable BytesMut --SEND--> TCP socket

Plan 6 candidate:
  local file --io_uring SPLICE--> shard-owned pipe --io_uring SPLICE--> TCP socket
```

The ORPC protocol prefix is still generated in memory and sent before the splice payload. The optimization targets the 16 KiB same-shard Compio read path; it must not change framing, counts, bytes, cursor semantics, fallback behavior, or the existing FUSE/client workload.

The benchmark question is:

> Can an opt-in Compio splice read reduce Worker CPU or improve throughput without a tail-latency regression, while preserving exact framing and lifecycle correctness?

A zero-copy source structure is not sufficient evidence. Splice introduces two io_uring submissions per read and a shared pipe lifecycle, so local and cross-host evidence are required before acceptance.

## Relationship to Earlier Plans

Plan 6 is an independent optimization from the accepted T2–T5 work.

- T2 scalar `SEND` framing remains fixed.
- T3 read-buffer reuse remains fixed in the control path.
- T4 shard-local operation/byte admission remains fixed.
- T5 exact counters remain fixed and must not be sampled.
- Optional stage/profile instrumentation remains off for production trials.
- Existing exact read-count, byte-count, path, fallback, and error proof remains enabled.

T6-A handler-lock consolidation is not part of the Plan 6 controlled delta. Use a Plan 6 control and candidate from the same source where the only runtime difference is `compio_splice_read = false` versus `true`. If T6-A is later promoted as a base, both Plan 6 binaries must contain it; do not compare one side with T6-A and the other without it.

## Configuration Contract

### New option

```toml
[worker]
compio_splice_read = false
```

The configuration field is deliberately separate from legacy `worker.enable_splice`.

- `enable_splice` configures the existing Tokio/pipe path.
- `compio_splice_read` controls only Compio same-shard file-read response transfer.
- One switch must never implicitly enable the other.

### Required propagation

```text
WorkerConf.compio_splice_read
  -> ClusterConf::worker_server_conf()
  -> ServerConf.compio_splice_read
  -> Compio ShardConfig.splice_read
  -> CompioConnectionIo / shard splice state
```

The first configuration commit may stop at `ServerConf`; the behavior implementation must complete the remaining propagation in its own commit.

### Default and validation

`compio_splice_read` defaults to `false` in both `WorkerConf` and `ServerConf`.

Validation rules:

```text
true => network_backend == Compio
true => compio_async_read == true
false => no pipe allocation, no splice submission, no extra hot-path branch after normal compile-time/runtime checks
```

Recommended error messages:

```text
worker.compio_splice_read requires network_backend = compio
worker.compio_splice_read requires compio_async_read = true
Compio splice read requires the Compio network backend
Compio splice read requires asynchronous Compio reads
```

### Example configuration

Keep the production example opt-in and commented:

```toml
# Zero-copy local-file payload transfer on one Compio shard. Experimental.
# Requires network_backend = "compio" and compio_async_read = true.
# compio_splice_read = false
```

## Phase 6.0: Configuration-Only Commit

The first commit adds the gate without implementing splice.

### Files

- `crates/common/curvine-config/src/worker_conf.rs`
  - add `pub compio_splice_read: bool` next to `compio_async_read`;
  - default it to `false`;
  - validate dependencies;
  - add default and TOML parsing tests.
- `crates/common/curvine-config/src/cluster_conf.rs`
  - propagate the field into `ServerConf`;
  - extend the existing server-config propagation test.
- `crates/core/rpc/src/server/server_conf.rs`
  - add the field with a documented default;
  - validate backend and async-read dependencies;
  - test default/invalid/valid combinations.
- `etc/curvine-cluster.toml`
  - document the opt-in switch as disabled/commented.

### Required no-op proof

With `compio_splice_read = false`:

- no pipe object is created;
- no splice opcode is submitted;
- no response representation changes;
- existing `READ -> BytesMut -> SEND` framing remains byte-identical;
- normal Compio and Tokio read tests pass unchanged.

This configuration-only commit must not contain profiling, benchmark, or production splice behavior.

Suggested commit:

```text
feat(config): add opt-in Compio splice read gate
```

## Runtime Design

### Eligibility

The splice route is considered only for requests that already qualify for the existing Compio same-shard local-file path:

- RPC code is `ReadBlock`;
- status is `Running`;
- Compio backend and async read are enabled;
- `compio_splice_read` is enabled;
- the active handler is the matching `Reader` session;
- the request ID matches;
- the storage context supports a positional local-file read;
- checksum verification is not required by the session;
- the read is within the Worker’s physical block extent;
- the planned payload fits one available shard-local pipe staging slot;
- shared operation/byte admission is available.

A request that is ineligible for the existing Compio route must retain the existing fallback exactly once. A request that reaches the Compio route but cannot use splice must use an explicit pre-prefix fallback path or fail configuration/initialization; it must not silently produce a mixed ownership path.

### Preferred payload state machine

```mermaid
stateDiagram-v2
    [*] --> BufferedRead: splice disabled
    [*] --> Prepare: splice enabled

    Prepare --> IneligibleFallback: unsupported Compio/Splice eligibility
    Prepare --> Acquire: eligible
    Acquire --> FileToPipe: pipe + operation + byte permits
    FileToPipe --> SpliceBufferedFallback: recoverable pre-prefix failure
    FileToPipe --> Commit: exact payload staged

    Commit --> PrefixSent: exact Worker cursor commit + ORPC prefix
    PrefixSent --> PipeToSocket: spill staged payload
    PipeToSocket --> [*]: exact bytes written
    PipeToSocket --> AbortConnection: error after prefix

    IneligibleFallback --> BufferedRead
    SpliceBufferedFallback --> BufferedRead
    BufferedRead --> [*]
    AbortConnection --> [*]
```

The response framing has one authoritative payload owner:

```text
buffered mode: CompioReadBytes / CompioReadGuard
splice mode:   CompioSplicePayload / shard-local pipe lease
```

Do not mirror bytes in a buffer and pipe. Do not keep an extra cursor owner. Do not use `UnsafeCell` or unsynchronized shared state.

### Shard-local pipe ownership

A splice transfer needs a pipe because Linux splice requires a pipe endpoint. The pipe resources belong to the Compio shard, not the Worker mutex and not Tokio.

```text
Compio shard (!Send)
  |- shared read operation admission
  |- shared read byte admission
  |- shared cancellation registry
  `- bounded pipe-slot pool
       |- checked-out by one in-flight splice response
       `- capacity known before eligibility
```

Rules:

- a pipe slot has one writer/end and one reader/end owner at a time;
- no two responses use the same slot concurrently;
- pool entries are returned only after exact socket drain or connection abort cleanup;
- pool size and ring admission are bounded;
- file descriptors do not cross a shard/proactor thread;
- a request may not wait indefinitely for a pipe slot during shutdown;
- cancellation removes only the active transfer and never another request’s slot.

The pool implementation may start with one slot per concurrently admitted splice operation. Its final capacity is determined by local measurement and must not be set to the connection limit without an explicit file-descriptor/memory rationale.

### File-to-pipe stage

Use the local file descriptor already owned by `CompioConnectionIo` and an explicit positional offset. Do not depend on or mutate a shared file cursor.

For one planned payload:

```text
file offset = plan.device_offset + completed_file_bytes
remaining   = plan.read_len - completed_file_bytes
pipe write  = splice(file, pipe_write, remaining, SPLICE_F_NONBLOCK)
```

Requirements:

- repeat after a partial completion;
- reject `0` before the exact length as unexpected EOF;
- handle `EINTR`, nonblocking readiness/backpressure, and short transfers without busy-spinning;
- attach the existing shard cancellation token to the submission;
- retain operation and byte admission while the pipe contains response bytes;
- fall back to the existing positional READ only before Worker cursor commit and before any ORPC prefix is sent;
- never silently restart after a partial pipe fill without first discarding/draining that pipe slot.

The local prototype must establish whether staging the whole target payload into one pipe is viable at the mandatory request sizes. If the pipe cannot hold the payload, the response either uses a bounded chunked state machine or falls back to the existing read path. The initial benchmark must not quietly change request size or pipeline depth.

### Worker completion

After exact file-to-pipe staging succeeds:

- call the existing `finish_compio_read` logic exactly once;
- commit the positional cursor using the exact payload length;
- update exact T5 counters once;
- build the same success response protocol as the buffered path;
- keep the pipe lease/permits alive through socket transfer.

This preserves the current semantic boundary: the cursor and read metrics are committed after storage completion, before network delivery. A later socket failure aborts the connection; it must not commit a second time and must not retry the response on another writer.

### Prefix and pipe-to-socket stage

Compio framing must write:

```text
ORPC protocol prefix declaring payload length N
then exactly N bytes from the staged pipe
```

Do not concatenate the payload into a user-space `BytesMut`. The prefix write may use the existing scalar write path. Then submit:

```text
splice(pipe_read, TCP write half, remaining, SPLICE_F_NONBLOCK)
```

After the first prefix byte is written:

- no buffered fallback is allowed;
- a splice error closes/abandons the connection;
- partial progress is retried until exact completion;
- the next request is not read on that connection until exact completion or abort;
- the pipe slot and all admission permits are released exactly once.

## Metrics and Correctness Proof

Keep existing exact metrics authoritative:

```text
read_count / read_bytes
compio_read_count / compio_read_bytes
compio_read_error_count
compio_sync_read_fallback_count
```

Add only the minimum route proof needed to detect Plan 6 fallback. A preferred counter is exceptional-path only:

```text
compio_splice_read_fallback_count
```

It increments only when an otherwise eligible splice request takes a recoverable pre-prefix fallback. Normal `splice` success therefore adds no extra exact counter update to the hot path.

Production benchmark acceptance requires:

```text
FIO completed reads == read_count delta
FIO completed bytes == read_bytes delta
compio_read_count delta == read_count delta
compio_read_bytes delta == read_bytes delta
compio_sync_read_fallback_count delta == 0
compio_splice_read_fallback_count delta == 0
compio_read_error_count delta == 0
```

The candidate must also prove at startup that `compio_splice_read=true` reached every Compio shard. Optional operation-type diagnostics may exist only behind a non-production feature and must be absent from benchmark binaries.

## Error and Cancellation Rules

| Failure point | Response |
|---|---|
| Ineligible before prepare | Existing synchronous fallback |
| Pipe admission closed during shutdown | Cancel/abort without protocol response |
| Pipe acquisition unavailable | Existing bounded wait, then abort on shutdown |
| File-to-pipe unsupported before any bytes move | Recoverable fallback; increment splice fallback |
| File-to-pipe partial then terminal error | Drain/discard slot; fallback only if cursor was not committed and prefix was not sent |
| Worker finish/cursor validation error | Return the existing error response; recycle slot without a network payload |
| Prefix write failure | Abort connection; no payload splice |
| Pipe-to-socket partial/error | Abort connection; never switch to buffered payload |
| Peer close/cancellation | Cancel io_uring operation, release file/pipe/permits exactly once |
| Shard shutdown | Close admission, cancel active reads, wake pipe waiters, drain/reap slots |

## Tests

### Configuration tests

- `WorkerConf::default().compio_splice_read == false`;
- missing TOML field remains false;
- `compio_splice_read = true` parses exactly;
- true requires Compio backend;
- true requires `compio_async_read`;
- propagation to `ServerConf` is exact;
- `enable_splice` does not enable `compio_splice_read`, or vice versa.

### Compio/RPC unit tests

- one exact 16 KiB file-to-pipe transfer;
- partial file-to-pipe completion;
- EOF before requested length;
- pipe-to-socket partial writes;
- prefix ordering before payload;
- cancellation before staging;
- cancellation during staging;
- cancellation during socket drain;
- peer close after prefix;
- no busy-spin on nonblocking `EAGAIN`;
- shutdown wakes a pipe waiter;
- slot cannot be leased twice;
- returned slot has no stale pipe bytes;
- operation/byte permit balance after success and every error path;
- frame limit enforcement is unchanged.

### Worker lifecycle tests

- same request ID completes and commits once;
- request-ID mismatch retires the handler and clears local file state;
- ineligible sparse/checksum/SPDK/short-circuit session falls back exactly once;
- first read transfers the descriptor exactly once;
- later reads reuse the Compio-local descriptor;
- descriptor cannot cross read sessions;
- no Worker mutex guard is held across any splice `.await`;
- Open/Running/Complete wire behavior is unchanged;
- exact T5 read metrics remain stable across repeated scrapes.

### End-to-end tests

- enabled 16 KiB local random reads match byte-for-byte;
- explicit offsets and backward seeks match;
- concurrent 16-reader QD1 reads remain isolated;
- zero sync/splice fallback in an eligible-only workload;
- zero short/drop/error I/O;
- sparse-tail and checksum sessions still use their established fallback;
- Complete after a successful splice retires the same session.

## Local-First Benchmark

### Stage 0: disabled control

Build the splice-capable source with `compio_splice_read=false` and prove no pipe creation or splice op is reached. This is the no-op/performance preservation control.

### Stage 1: primitive splice microbenchmark

Compare, on one pinned CPU and one Compio proactor:

```text
READ 16 KiB -> SEND 16 KiB
SPLICE file -> pipe -> socket 16 KiB
```

Measure:

- wall time per operation;
- CPU cycles/instructions if perf access is available;
- context switches and EAGAIN retries;
- bytes/read count/short transfer proof;
- ring submissions and completions per operation;
- pipe allocation and reuse behavior.

This establishes whether two splice SQEs can outperform one READ plus one SEND before an expensive full-stack run.

### Stage 2: local Compio E2E screen

Use:

- 16 KiB;
- 16 readers;
- QD1;
- warm page cache;
- Compio event interval 128;
- 3 repetitions;
- 60-second measured window;
- stage/profile instrumentation off;
- exact correctness and route-fallback counters on;
- fixed one-shard CPU affinity;
- paired `false`/`true` order alternation.

### Local stop gates

Stop before cross-host trials if any applies:

- local splice success requires more CPU per read than buffered READ+SEND;
- extra io_uring submissions dominate and do not reduce CPU;
- pipe lease wait/serialization appears at 16 readers;
- p99/p99.9 regress repeatably;
- eligible splice fallback is nonzero;
- cancellation or partial-write tests expose ambiguous ownership;
- improvement cannot exceed `max(3%, trial CV)` or a repeatable 5% CPU-per-I/O gain without throughput/tail regression.

A local result is a screening result only. It cannot prove remote throughput or tail improvement.

## Cross-Host A/B Matrix

Run only after the local gate and all correctness suites pass.

The control and candidate use the same binary hash when possible, differing only by runtime configuration. This isolates splice route selection from compilation and source differences.

| Parameter | Mandatory value |
|---|---|
| Control | `compio_splice_read = false` |
| Candidate | `compio_splice_read = true` |
| Request size | 16 KiB |
| FIO jobs | 16 |
| Queue depth | 1/job |
| Cache | cold, warm |
| Worker topology | 2 physical, 3 logical |
| Repetitions | 3/cell |
| Event interval | 128 |
| Warm window | 60 seconds |
| Cold window | 10 seconds |
| Total | 24 trials |
| Stage/profile instrumentation | off |
| Exact correctness counters | on |
| FUSE/client workload | unchanged |

Optional sensitivity points:

- 1 KiB, 8 KiB, 16 KiB, 64 KiB, 128 KiB;
- 16 and 32 jobs, only after the 16-job mandatory point;
- pipe-slot pool size sensitivity only as a separate diagnostic, never mixed into the main A/B.

## Acceptance Gates

### Correctness

All 24 production trials must have:

- zero FIO errors;
- zero short or dropped I/O;
- exact count and byte proof;
- zero synchronous Compio fallback;
- zero Plan 6 splice fallback;
- unchanged request path proof;
- no connection leak or cancellation imbalance.

### Performance

A Plan 6 performance claim requires either:

```text
warm IOPS improvement > max(3%, control CV, candidate CV)
```

or:

```text
CPU per I/O improvement >= 5% repeatably,
with no material throughput, mean, p99, or p99.9 regression
```

At least two of three paired repetitions must support the direction. A one-trial win, a local-only win, or an aggregate hidden behind increased fallback/tail variance is not accepted.

### Structural-only result

If splice is functionally correct but no threshold is met, retain the opt-in gate only as an experimental path or remove the implementation. Do not claim a production performance gain. In particular, a reduction in copied bytes alone is not an end-to-end performance result.

## Implementation Order

1. **P6-0: config gate** — add the `false` default, validation, propagation, docs, and tests; no runtime behavior.
2. **P6-1: shard pipe pool** — bounded `!Send` pipe-slot ownership and shutdown/cancellation tests.
3. **P6-2: file-to-pipe submission** — explicit-offset Compio splice staging with exact partial/EINTR/EOF handling.
4. **P6-3: splice response framing** — protocol-prefix plus external payload owner; no duplicate buffer/pipe data.
5. **P6-4: pipe-to-socket submit and cleanup** — exact drain, close-on-error, permit and slot release.
6. **P6-5: functional integration** — metrics, fallback proof, Worker cursor/lifecycle, E2E tests.
7. **P6-6: local gate** — primitive and 16-job Compio E2E paired screen.
8. **P6-7: cross-host matrix** — mandatory 24 trials only after P6-6 passes.

Suggested commits:

```text
P6-0 feat(config): add opt-in Compio splice read gate
P6-1 feat(rpc): add bounded Compio shard pipe pool
P6-2 feat(rpc): stage Compio reads through splice pipes
P6-3 feat(rpc): write Compio read payloads from splice pipes
P6-4 test(rpc): verify Compio splice lifecycle and fallbacks
```

Each commit must compile and test independently. P6-0 must be shippable with no behavior change.

## Primary Risks

| Risk | Mitigation |
|---|---|
| Two splice SQEs are slower than READ+SEND at 16 KiB | Primitive and local E2E stop gate before cross-host work |
| Shared pipe serializes a shard | Bounded concurrent slot pool with wait/pressure tests; reject one-shard bottleneck |
| Pipe capacity is too small | Known slot capacity and explicit fallback/chunking design; never reallocate mid-transfer |
| Prefix and payload get reordered | One response writer per connection; prefix fully awaited before pipe drain |
| Error after prefix cannot fall back | Close the connection; no protocol-level retry |
| Stale bytes remain in recycled pipe | Exact drain on success and explicit discard/drain on abort before reuse |
| Descriptor ownership diverges | Continue using `CompioConnectionIo` as one descriptor owner; move pipe separately |
| Cursor commits twice | Existing finish path called once after complete file-to-pipe staging |
| Cancellation leaks operation/byte permits | RAII guards with success, partial, peer-close, and shutdown tests |
| Optional metrics hide the real cost | Production performance trials disable them |
| `enable_splice` accidentally changes Compio behavior | Separate flags and explicit independence tests |

## Final Deliverables

- Plan 6 configuration-only commit with `compio_splice_read = false`;
- optional Compio splice runtime implementation behind that gate;
- bounded shard-local pipe ownership and lifecycle tests;
- exact correctness and fallback proof;
- primitive/local profile evidence;
- paired `false` versus `true` cross-host matrix only if justified;
- final report that separates copy elimination, structural behavior, and measured performance;
- sensitive-data review before any commit, push, PR, or published report.

## Decision Rule

If the local primitive or 16-job E2E screen shows that the two-splice path does not save repeatable CPU or improve throughput, stop before cross-host trials. The disabled configuration remains safe and harmless.

If local evidence is favorable and correctness is complete, the only accepted performance comparison is the isolated `compio_splice_read=false` control against `compio_splice_read=true` candidate under the mandatory matrix.
