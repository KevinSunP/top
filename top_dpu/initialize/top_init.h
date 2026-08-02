#ifndef TOP_INIT_H
#define TOP_INIT_H

#include "../top_ctx.h"

int top_bootstrap(top_ctx_t *ctx, int *argc, char ***argv);
int top_init(top_ctx_t *ctx);
int top_start_rnet(top_ctx_t *ctx);
int top_set_worker_cnt(top_ctx_t *ctx, int worker_cnt);
void top_mapper_rnet_push_cb(int status, void *ctx);

#endif  // TOP_INIT_H
