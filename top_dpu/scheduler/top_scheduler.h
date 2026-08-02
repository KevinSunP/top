#ifndef TOP_SCHEDULER_H
#define TOP_SCHEDULER_H

#include "../top_ctx.h"

struct top_scheduler_args {
    top_ctx_t *ctx;
};

int top_scheduler_run(top_ctx_t *ctx);
int top_scheduler_run_arg(void *arg);

#endif  // TOP_SCHEDULER_H
