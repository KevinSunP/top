# Startup Race Solution

## Current RNET Status

The latest RNET implementation is progress-driven: its OOB and RDMA polling
threads can receive data after `rnet_init()`, but user push/pull callbacks are
not invoked until TOP calls `rnet_progress()`.

That removes the original "callback runs while `worker_cnt == 0`" failure mode
as long as the scheduler does not call `rnet_progress()` too early. `top_init()`
may initialize RNET, because RNET only queues events until explicit progress.
It does not remove the ordering requirement entirely:

- worker routing must be ready before `rnet_progress()` can dispatch pushes
- the scheduler/progress loop must call `rnet_progress()` so RNET push receive
  handlers and mapper push completion callbacks run
- RNET chunk sizing must fit TOP block sizing before `rnet_init()`

The implemented startup model is therefore:

1. `top_init(ctx)` initializes local/host/shuffle state and starts RNET OOB/CQ
   threads.
2. caller launches workers and sets `ctx->worker_cnt` through
   `top_set_worker_cnt(ctx, actual_worker_cnt)`.
3. caller starts the scheduler/progress loop.
4. the scheduler/progress loop calls `rnet_progress()` regularly.

## Problem

With the old RNET behavior, `top_init()` did two different jobs at once:

1. It initializes static/local/shuffle-round data structures.
2. It also enables asynchronous subsystems, especially RNET receive.

This creates a startup race:

- `rnet_init()` starts its own background threads, so incoming push traffic can arrive immediately.
- At that point, `worker_cnt` is still `0`.
- The receiver callback may therefore see a real block before worker routing is ready.
- Reducer-side bypass DMA can also be submitted before the scheduler/progress side exists to consume DMA completions and send host `MSG_WAIT` / `MSG_FREE`.

By contrast, the old design did not stop at initialization. After init, it immediately:

1. launched worker threads,
2. established the actual `worker_cnt`,
3. launched the RDMA/network thread,
4. entered the scheduler loop on the main lcore.

So the old design had its runtime machinery active before remote traffic was allowed to matter.

## Root Cause

There are two different kinds of subsystems:

### 1. Passive / explicit-progress subsystems

These do not do useful asynchronous work unless some TOP thread drives them:

- CC wrapper: progress happens inside `cc_recv_msg()` / `cc_send_msg()`
- DMA wrapper: completion handling happens when something calls `dma_grab_completion()`

If no scheduler/progress thread exists, these parts are effectively stalled.

### 2. Active / self-threaded subsystems

These can start doing work immediately after init:

- RNET starts its own OOB thread
- RNET starts its own completion thread

So calling `rnet_init()` from `top_init()` was enough to make RNET receive active, even if TOP itself had not started workers or scheduler logic yet.

That is the race.

## Correct Fix

The clean fix for the redesigned RNET is:

- `top_init()` may start RNET OOB/CQ threads.
- user callbacks must only run from the scheduler through `rnet_progress()`.
- the scheduler must not call `rnet_progress()` before worker routing is ready.

## Recommended Startup Model

For one shuffle round and one fixed `top_mode`, the recommended sequence is:

1. `top_bootstrap(ctx, &argc, &argv)`
2. `top_init(ctx)`
3. launch worker threads
4. set the actual worker count
5. start scheduler/progress thread, which calls `rnet_progress()`

The key rule is:

- no remote push callback should be dispatched before worker routing and scheduler/progress are ready

## Best Structural Change

With the redesigned RNET, `rnet_wrapper_init(ctx)` can stay inside
`top_init()`. The important structural boundary is not RNET initialization, but
RNET progress:

- `top_init()` registers handlers and starts RNET OOB/CQ threads
- worker startup establishes `ctx->worker_cnt`
- the scheduler owns `rnet_progress()`

This matches the true dependency order because receiver callbacks are only
dispatched by scheduler progress.

## Why Progress Ordering Is Enough

RNET can start inside `top_init()` because incoming data only creates queued
RNET events. TOP push/pull handlers are not invoked until the scheduler calls
`rnet_progress()`.

Therefore the callback-side policy is simple:

- do not call `rnet_progress()` before workers are launched and `worker_cnt` is
  established
- once scheduler progress begins, callbacks may route work normally

## Minimal State

With progress-based RNET, the following state is enough:

- `ctx->worker_cnt`
- `ctx->configured_worker_cnt`
- `ctx->rnet_ready`
- existing `worker_all_started` barrier, now used for real startup ordering

Suggested meaning:

- `worker_cnt`: actual launched worker count
- `rnet_ready`: RNET library initialized and handlers registered

## Callback Policy

Receiver callback should assume:

- if it is installed and active, runtime is already ready

That keeps the callback simple:

- bypassed block: DMA to host, numbered by `wait_send_counter[rid]`
- non-bypassed block: route to `read_aggr_ring[rid % worker_cnt]`

No startup-time special case should be needed inside the normal callback.

## Scheduler Requirement

Even in push mode, reducer-side bypass handling still needs scheduler/progress support.

Reason:

- the receiver callback can submit DMA immediately
- but DMA completion still must later be consumed
- host wait/free batching still must later be sent
- attached `dma_task_data_t` still must later be reclaimed

Therefore:

- workers alone are not enough
- scheduler/progress thread must also be started before enabling receive

## Mapper Side

Mapper-side RNET push does not need a receive callback.

But it still needs:

- peer routing information such as `rid -> peer IP`
- a push completion callback to free the RNET send buffer chunk

The current TOP-side callback for that is:

- `top_mapper_rnet_push_cb(...)`

## Concrete Recommendation

Use this split:

### `top_bootstrap()`

- EAL init
- DOCA log init
- signal handler init

### `top_init()`

- DPDK rings/mempools
- COMCH init and host connection
- DMA init
- local mmap/mempool init
- host-exported mmap import
- shuffle message init
- mode-specific structures

`top_init()` also initializes RNET. This starts RNET's internal OOB/CQ threads
but does not dispatch TOP callbacks.

### Runtime Start

- launch workers
- set `ctx->worker_cnt`
- release startup barrier
- launch scheduler/progress thread
- scheduler calls `rnet_progress()`

## Final Answer

After `top_init()` alone, the new design is **not** yet equivalent to the old design.

What is missing is not mostly more structure initialization, but correct runtime activation order.

The correct fix is:

- separate initialization from runtime start
- start workers first
- establish actual `worker_cnt`
- start scheduler/progress thread
- only then enable RNET receive

That removes the startup race and makes the new design match the old design's behavior.
