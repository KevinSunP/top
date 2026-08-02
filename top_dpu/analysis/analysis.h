#ifndef TOP_DPU_ANALYSIS_H
#define TOP_DPU_ANALYSIS_H

#include "../block_metadata.h"
#include "../top_ctx.h"

#include <stdbool.h>
#include <stddef.h>

bool top_analysis_block_logs_enabled(const top_ctx_t *ctx);
size_t top_analysis_block_total_size(const struct block_metadata_t *block_meta);

void top_analysis_log_block_event(const top_ctx_t *ctx, const char *event,
    const struct block_metadata_t *block_meta);
void top_analysis_log_spill_event(const top_ctx_t *ctx, const char *event,
    const struct block_metadata_t *block_meta, int current_blocks);

#endif  // TOP_DPU_ANALYSIS_H
