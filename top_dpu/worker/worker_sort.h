#ifndef WORKER_SORT_H
#define WORKER_SORT_H

#include "../top_ctx.h"

struct worker_sort_args {
    top_ctx_t *ctx;
    int worker_id;
    int mapper_call_ratio;
    int read_sort_call_ratio;
};

int worker_sort_run(top_ctx_t *ctx, int worker_id);
int worker_sort_run_with_ratio(top_ctx_t *ctx, int worker_id,
    int mapper_call_ratio, int read_sort_call_ratio);
int worker_sort_run_arg(void *arg);

int worker_sort_process_block(top_ctx_t *ctx, int worker_id,
    struct block_metadata_t *block_meta);
int worker_sort_process_read_block(top_ctx_t *ctx, int worker_id,
    struct block_metadata_t *block_meta);

#endif  // WORKER_SORT_H
