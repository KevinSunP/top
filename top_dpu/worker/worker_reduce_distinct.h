#ifndef WORKER_REDUCE_DISTINCT_H
#define WORKER_REDUCE_DISTINCT_H

#include <stdbool.h>

#include "../top_ctx.h"

#ifdef __cplusplus
extern "C" {
#endif

struct worker_reduce_distinct_args {
    top_ctx_t *ctx;
    int worker_id;
    bool enable_spill_back_compute;
    int mapper_call_ratio;
    int read_aggr_call_ratio;
};

int worker_reduce_distinct_run(top_ctx_t *ctx, int worker_id,
    bool enable_spill_back_compute);

int worker_reduce_distinct_run_with_ratio(top_ctx_t *ctx, int worker_id,
    bool enable_spill_back_compute, int mapper_call_ratio,
    int read_aggr_call_ratio);

int worker_reduce_distinct_run_arg(void *arg);

int worker_reduce_distinct_process_block(top_ctx_t *ctx, int worker_id,
    bool enable_spill_back_compute,
    struct block_metadata_t *block_meta);

int worker_reduce_distinct_process_read_block(top_ctx_t *ctx, int worker_id,
    struct block_metadata_t *block_meta);

#ifdef __cplusplus
}
#endif

#endif  // WORKER_REDUCE_DISTINCT_H
