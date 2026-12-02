#ifndef TOP_REFERENCE_H
#define TOP_REFERENCE_H
#include <statistics/statistics.h>

int top_reference_partition(const top_ctx_t *ctx, int key);
const char *top_reference_reduce_name(const top_ctx_t *ctx);
int top_reference_prepare(top_ctx_t *ctx, kv_pair_t *global, size_t count);
int top_reference_validate(top_ctx_t *ctx, top_validation_summary_t *summary);
int top_reference_export(top_ctx_t *ctx);

#endif
