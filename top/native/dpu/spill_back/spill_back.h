#ifndef SPILL_BACK_H
#define SPILL_BACK_H

#include <top_ctx.h>
#include <thread_msg.h>

#include <doca_error.h>

#include <stdbool.h>
#include <stddef.h>

/* One stable descriptor per Host spill slot; no allocation per spilled block.
 * The remote mempool owns the slot until its retrieved copy is accepted by
 * RNET. Only the slot owner may change this descriptor. */
struct spill_back_entry {
    void *remote_addr;
    struct block_metadata_t meta;
};

bool spill_back_enabled(const top_ctx_t *ctx);
bool spill_back_dma_completion_is_spill(const struct dma_task_data_t *data);

/* Worker-safe spill request. block_meta must be heap-owned and is consumed on
 * success. The actual DMA submission is queued for the scheduler. */
int spill_back_block(top_ctx_t *ctx, struct block_metadata_t *block_meta);

/* Try normal RNET push first. If no send chunk or queue space is available,
 * fall back to spill_back_block(). block_meta must be heap-owned and is
 * consumed only on success. */
int spill_back_push_or_spill(top_ctx_t *ctx, const char *peer_ip,
    struct block_metadata_t *block_meta, rnet_push_cb_t push_cb,
    void *push_ctx);

/* Scheduler poll hook: if a spilled block exists and an RNET send chunk is
 * available, enqueue host-to-DPU DMA to retrieve one spilled block. */
int spill_back_retrieve(top_ctx_t *ctx);

/* Scheduler DMA completion hook for BLOCK_SPILLED_BACK and
 * BLOCK_SPILLED_RETRIEVE completions. */
int spill_back_handle_dma_completion(top_ctx_t *ctx, doca_error_t dma_result,
    struct dma_task_data_t *data,
    rnet_push_cb_t push_cb, void *push_ctx);

#endif  // SPILL_BACK_H
