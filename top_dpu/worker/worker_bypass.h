#ifndef WORKER_BYPASS_H
#define WORKER_BYPASS_H

#include "../top_ctx.h"

struct worker_bypass_args {
    top_ctx_t *ctx;
    int worker_id;
};

int worker_bypass_run(top_ctx_t *ctx, int worker_id);
int worker_bypass_run_arg(void *arg);

int worker_bypass_process_block(top_ctx_t *ctx, int worker_id,
    struct block_metadata_t *block_meta);

#endif  // WORKER_BYPASS_H
