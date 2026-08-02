# top_dpu Refactor Audit

This note records the behavioral differences I found while comparing
`top_dpu` with `/home/ksun/Desktop/code/spark_dma_dpu_with_agent`.

## Confirmed Intentional Differences

- RNET replaces the original in-file RDMA state. The old global
  `rdma_send_ring`, `rdma_read_ring`, send/read pools, and direct
  `rnet_response_t` construction are gone. Current workers call the new RNET
  push API and copy pushed remote blocks into local pools before routing.
- Local reducer blocks no longer bypass reducer-side aggregation
  unconditionally. In reduce/distinct, local blocks are routed to
  `read_aggr_ring[rid % worker_cnt]` unless bypass mode or the BYPASS flag
  explicitly requests direct host DMA.
- Sort no longer uses the original partial-sort skip path. Mapper-side sort
  and reducer-side sorter insertion are both run for normal blocks, with final
  dump after all mapper streams for a reducer are complete.
- Aggregation is unified under `aggregator_array_t`, replacing the original
  macro-selected hashmap/array code paths.
- DOCA workq-era synchronous wrappers are replaced with PE/callback wrappers.
  The steady-state scheduler now polls those wrappers non-blockingly.

## Correctness Fixes Applied

- `lib_wrappers/cc_common.c`: Comm Channel contexts are now connected to their
  PE with `doca_pe_connect_ctx()` before start, matching the DOCA Comch
  samples.
- `lib_wrappers/cc_common.c`: the server connection callback now reads
  connection state from the server context user data. The previous code read
  user data from the new connection before it was assigned.
- `lib_wrappers/cc_common.c`: the client status send now uses the same tracked
  send path as normal sends. The previous direct task path passed a different
  user-data type into the common send completion callback.
- `scheduler/top_scheduler.c`: scheduler shutdown no longer waits forever for
  Comch sends to complete. It flushes once, progresses the PE once, logs any
  remaining in-flight sends, and exits.
- `scheduler/top_scheduler.c`: the scheduler loop no longer sleeps after every
  polling pass, restoring the original "poll, do not wait" behavior.

## Remaining Logical Differences To Review On Hardware

- The original scheduler often blocked on exhausted pools. Current scheduler
  paths usually return host slots or drop/skip work on immediate resource
  exhaustion to avoid deadlock. This is safer for scheduler liveness, but it is
  not strictly identical under memory pressure.
- Worker paths still block/retry on resource exhaustion, as in the original
  worker-side logic. This is outside the scheduler deadlock path but should be
  watched during spill-heavy tests.
- RNET push completion and buffer ownership are now callback-driven by the new
  RNET library. This replaces old explicit RDMA send/read completion handling.
- Sort finalization depends on `read_scope_recv_counter`/sorter state in the
  split worker implementation rather than the original single-file sorter
  globals. The intended workflow is equivalent, but this should be a primary
  target for few-shot hardware debugging.
