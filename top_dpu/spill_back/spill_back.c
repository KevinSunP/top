#include "spill_back.h"
#include "../analysis/analysis.h"

#include <doca_log.h>
#include <rte_ring.h>

#include <errno.h>
#include <stdlib.h>
#include <string.h>

DOCA_LOG_REGISTER(SPILL_BACK)

static size_t
spill_back_block_total_size(const struct block_metadata_t *block_meta)
{
    return sizeof(struct block_metadata_t) + block_meta->size;
}

static bool
spill_back_ctx_ready(const top_ctx_t *ctx)
{
    return ctx != NULL &&
        ctx->config.enable_spill_back &&
        ctx->local_spill_buf_mempool != NULL &&
        ctx->local_spill_buf_mmap != NULL &&
        ctx->spill_data_mmap != NULL &&
        ctx->remote_spill_data_mempool != NULL &&
        ctx->spill_ring != NULL &&
        ctx->dma_ring != NULL &&
        ctx->dma_task_pool != NULL &&
        ctx->dma_task_data_pool != NULL;
}

static struct dma_task_t *
spill_back_alloc_dma_task(top_ctx_t *ctx)
{
    struct dma_task_t *dma_task = NULL;

    while(!ctx->force_quit) {
        if(rte_mempool_get(ctx->dma_task_pool, (void **)&dma_task) == 0) {
            return dma_task;
        }
        dma_task = NULL;
    }

    return NULL;
}

static struct dma_task_data_t *
spill_back_alloc_task_data(top_ctx_t *ctx)
{
    struct dma_task_data_t *task_data = NULL;

    while(!ctx->force_quit) {
        if(rte_mempool_get(ctx->dma_task_data_pool, (void **)&task_data) == 0) {
            return task_data;
        }
        task_data = NULL;
    }

    return NULL;
}

static int
spill_back_ring_enqueue(top_ctx_t *ctx, void *remote_addr)
{
    while(rte_ring_enqueue(ctx->spill_ring, remote_addr) != 0) {
        if(ctx->force_quit) {
            return -1;
        }
    }

    return 0;
}

static int
spill_back_dma_ring_enqueue(top_ctx_t *ctx, struct dma_task_t *dma_task)
{
    while(rte_ring_enqueue(ctx->dma_ring, dma_task) != 0) {
        if(ctx->force_quit) {
            return -1;
        }
    }

    return 0;
}

static void
spill_back_push_cb(int status, void *ctx)
{
    (void)ctx;

    if(status != 0) {
        DOCA_LOG_ERR("RNET push for spill-back block failed: %d", status);
    }
}

bool
spill_back_enabled(const top_ctx_t *ctx)
{
    return spill_back_ctx_ready(ctx);
}

bool
spill_back_dma_completion_is_spill(const struct dma_task_data_t *data)
{
    return data != NULL &&
        (data->meta.state == BLOCK_SPILLED_BACK ||
         data->meta.state == BLOCK_SPILLED_RETRIEVE);
}

int
spill_back_block(top_ctx_t *ctx, struct block_metadata_t *block_meta)
{
    struct dma_task_t *dma_task;
    struct dma_task_data_t *task_data;
    struct block_metadata_t *spill_addr;
    void *remote_addr;
    size_t total_size;

    if(!spill_back_ctx_ready(ctx) || block_meta == NULL) {
        return -1;
    }

    total_size = spill_back_block_total_size(block_meta);
    if(total_size > (size_t)ctx->config.block_size) {
        DOCA_LOG_ERR("Invalid spill-back block size: total=%zu block_size=%zu",
            total_size, (size_t)ctx->config.block_size);
        return -1;
    }

    remote_addr = mempool_remote_alloc(ctx->remote_spill_data_mempool);
    while(remote_addr == NULL && !ctx->force_quit) {
        remote_addr = mempool_remote_alloc(ctx->remote_spill_data_mempool);
    }
    if(remote_addr == NULL) {
        return -1;
    }

    spill_addr = (struct block_metadata_t *)mempool_alloc(ctx->local_spill_buf_mempool);
    while(spill_addr == NULL && !ctx->force_quit) {
        spill_addr = (struct block_metadata_t *)mempool_alloc(ctx->local_spill_buf_mempool);
    }
    if(spill_addr == NULL) {
        mempool_remote_free(ctx->remote_spill_data_mempool, remote_addr);
        return -1;
    }

    task_data = spill_back_alloc_task_data(ctx);
    if(task_data == NULL) {
        mempool_free(ctx->local_spill_buf_mempool, spill_addr);
        mempool_remote_free(ctx->remote_spill_data_mempool, remote_addr);
        return -1;
    }

    dma_task = spill_back_alloc_dma_task(ctx);
    if(dma_task == NULL) {
        rte_mempool_put(ctx->dma_task_data_pool, task_data);
        mempool_free(ctx->local_spill_buf_mempool, spill_addr);
        mempool_remote_free(ctx->remote_spill_data_mempool, remote_addr);
        return -1;
    }

    memcpy(spill_addr, block_meta, total_size);
    memset(task_data, 0, sizeof(*task_data));
    task_data->addr = spill_addr;
    task_data->remote_addr = remote_addr;
    task_data->send_addr = NULL;
    memcpy(&(task_data->meta), spill_addr, sizeof(task_data->meta));
    task_data->meta.state = BLOCK_SPILLED_BACK;

    memset(dma_task, 0, sizeof(*dma_task));
    dma_task->direction = DMA_TASK_DPU_TO_HOST;
    dma_task->src_addr = spill_addr;
    dma_task->dst_addr = remote_addr;
    dma_task->size = total_size;
    dma_task->src_mmap = ctx->local_spill_buf_mmap;
    dma_task->dst_mmap = ctx->spill_data_mmap;
    dma_task->data = task_data;

    if(spill_back_dma_ring_enqueue(ctx, dma_task) < 0) {
        rte_mempool_put(ctx->dma_task_pool, dma_task);
        rte_mempool_put(ctx->dma_task_data_pool, task_data);
        mempool_free(ctx->local_spill_buf_mempool, spill_addr);
        mempool_remote_free(ctx->remote_spill_data_mempool, remote_addr);
        return -1;
    }

    DOCA_LOG_DBG("Spill-back DMA queued: mid=%d rid=%d bid=%d size=%zu",
        block_meta->mid, block_meta->rid, block_meta->bid, total_size);
    /* Ownership of block_meta transfers here: its data was memcpy'd into the
     * DMA-registered spill_addr slot above, so the original heap block is done. */
    free(block_meta);
    return 0;
}

int
spill_back_push_or_spill(top_ctx_t *ctx, const char *peer_ip,
    struct block_metadata_t *block_meta, rnet_push_cb_t push_cb,
    void *push_ctx)
{
    size_t total_size;
    int ret;

    if(ctx == NULL || peer_ip == NULL || block_meta == NULL) {
        return -1;
    }

    total_size = spill_back_block_total_size(block_meta);
    if(total_size > (size_t)ctx->config.block_size) {
        DOCA_LOG_ERR("Invalid RNET push block size: total=%zu block_size=%" PRIu64,
            total_size, ctx->config.block_size);
        return -1;
    }

    ret = rnet_push(peer_ip,
                    block_meta->mid, block_meta->rid, block_meta->bid,
                    block_meta, total_size,
                    0,
                    (push_cb != NULL) ? push_cb : spill_back_push_cb, push_ctx);
    if(ret == 0) {
        top_analysis_log_block_event(ctx, "queued_remote", block_meta);
        free(block_meta);
        return 0;
    }

    if(ret == ENOSPC || ret == ENOMEM) {
        return spill_back_block(ctx, block_meta);
    }

    DOCA_LOG_ERR("RNET push failed before spill-back decision: %d", ret);
    return -1;
}

int
spill_back_retrieve(top_ctx_t *ctx)
{
    struct dma_task_t *dma_task;
    struct dma_task_data_t *task_data;
    void *remote_addr;
    void *spill_addr;

    if(!spill_back_ctx_ready(ctx)) {
        return -1;
    }

    /* Dequeue a spilled block address; if the ring is empty, bail early. */
    if(rte_ring_dequeue(ctx->spill_ring, &remote_addr) != 0) {
        return -1;
    }

    spill_addr = mempool_alloc(ctx->local_spill_buf_mempool);
    if(spill_addr == NULL) {
        spill_back_ring_enqueue(ctx, remote_addr);
        return -1;
    }

    task_data = spill_back_alloc_task_data(ctx);
    if(task_data == NULL) {
        mempool_free(ctx->local_spill_buf_mempool, spill_addr);
        spill_back_ring_enqueue(ctx, remote_addr);
        return -1;
    }

    dma_task = spill_back_alloc_dma_task(ctx);
    if(dma_task == NULL) {
        rte_mempool_put(ctx->dma_task_data_pool, task_data);
        mempool_free(ctx->local_spill_buf_mempool, spill_addr);
        spill_back_ring_enqueue(ctx, remote_addr);
        return -1;
    }

    memset(task_data, 0, sizeof(*task_data));
    task_data->addr = spill_addr;
    task_data->remote_addr = remote_addr;
    task_data->send_addr = NULL;  /* no pre-allocated RNET buffer needed */
    task_data->meta.state = BLOCK_SPILLED_RETRIEVE;

    memset(dma_task, 0, sizeof(*dma_task));
    dma_task->direction = DMA_TASK_HOST_TO_DPU;
    dma_task->src_addr = remote_addr;
    dma_task->dst_addr = spill_addr;
    dma_task->size = (size_t)ctx->config.block_size;
    dma_task->src_mmap = ctx->spill_data_mmap;
    dma_task->dst_mmap = ctx->local_spill_buf_mmap;
    dma_task->data = task_data;

    if(spill_back_dma_ring_enqueue(ctx, dma_task) < 0) {
        rte_mempool_put(ctx->dma_task_pool, dma_task);
        rte_mempool_put(ctx->dma_task_data_pool, task_data);
        mempool_free(ctx->local_spill_buf_mempool, spill_addr);
        spill_back_ring_enqueue(ctx, remote_addr);
        return -1;
    }

    DOCA_LOG_DBG("Spill-back retrieve DMA queued (HOST→DPU)");
    return 0;
}

static int
spill_back_complete_spill(top_ctx_t *ctx, struct dma_task_data_t *data)
{
    if(spill_back_ring_enqueue(ctx, data->remote_addr) < 0) {
        mempool_remote_free(ctx->remote_spill_data_mempool, data->remote_addr);
        mempool_free(ctx->local_spill_buf_mempool, data->addr);
        return -1;
    }

    mempool_free(ctx->local_spill_buf_mempool, data->addr);
    ++ctx->spilled_total_cnt;
    ++ctx->spilled_current_cnt;
    top_analysis_log_spill_event(ctx, "spill_push", &(data->meta),
        ctx->spilled_current_cnt);
    return 0;
}

static int
spill_back_complete_retrieve(top_ctx_t *ctx, struct dma_task_data_t *data,
    const char *peer_ip, rnet_push_cb_t push_cb, void *push_ctx)
{
    struct block_metadata_t *block_meta;
    const char *target_peer_ip;
    int ret;

    if(data->addr == NULL) {
        if(data->remote_addr != NULL) {
            spill_back_ring_enqueue(ctx, data->remote_addr);
        }
        return -1;
    }

    block_meta = (struct block_metadata_t *)data->addr;
    target_peer_ip = peer_ip;
    if(target_peer_ip == NULL && ctx->topology != NULL) {
        target_peer_ip = topology_peer_ip_for_reducer(ctx->topology,
            block_meta->rid);
    }
    if(target_peer_ip == NULL) {
        spill_back_ring_enqueue(ctx, data->remote_addr);
        mempool_free(ctx->local_spill_buf_mempool, data->addr);
        return -1;
    }

    if(spill_back_block_total_size(block_meta) > (size_t)ctx->config.block_size) {
        DOCA_LOG_ERR("Invalid retrieved spill-back block size: total=%zu block_size=%" PRIu64,
            spill_back_block_total_size(block_meta), ctx->config.block_size);
        spill_back_ring_enqueue(ctx, data->remote_addr);
        mempool_free(ctx->local_spill_buf_mempool, data->addr);
        return -1;
    }

    ret = rnet_push(target_peer_ip,
                    block_meta->mid, block_meta->rid, block_meta->bid,
                    block_meta, spill_back_block_total_size(block_meta),
                    0,
                    (push_cb != NULL) ? push_cb : spill_back_push_cb, push_ctx);

    mempool_free(ctx->local_spill_buf_mempool, data->addr);

    if(ret != 0) {
        DOCA_LOG_WARN("RNET push of retrieved spill-back block was not accepted: %d", ret);
        spill_back_ring_enqueue(ctx, data->remote_addr);
        return -1;
    }

    top_analysis_log_block_event(ctx, "queued_remote", &(data->meta));
    mempool_remote_free(ctx->remote_spill_data_mempool, data->remote_addr);
    --ctx->spilled_current_cnt;
    top_analysis_log_spill_event(ctx, "spill_retrieve", &(data->meta),
        ctx->spilled_current_cnt);
    return 0;
}

static int
spill_back_cleanup_failed_dma(top_ctx_t *ctx, struct dma_task_data_t *data)
{
    if(data->meta.state == BLOCK_SPILLED_BACK) {
        if(data->addr != NULL) {
            mempool_free(ctx->local_spill_buf_mempool, data->addr);
        }
        if(data->remote_addr != NULL) {
            mempool_remote_free(ctx->remote_spill_data_mempool, data->remote_addr);
        }
        return -1;
    }

    if(data->meta.state == BLOCK_SPILLED_RETRIEVE) {
        if(data->remote_addr != NULL) {
            spill_back_ring_enqueue(ctx, data->remote_addr);
        }
        if(data->addr != NULL) {
            mempool_free(ctx->local_spill_buf_mempool, data->addr);
        }
    }

    return -1;
}

int
spill_back_handle_dma_completion(top_ctx_t *ctx, doca_error_t dma_result,
    struct dma_task_data_t *data, const char *peer_ip,
    rnet_push_cb_t push_cb, void *push_ctx)
{
    int ret = -1;

    if(!spill_back_ctx_ready(ctx) || data == NULL) {
        return -1;
    }

    if(!spill_back_dma_completion_is_spill(data)) {
        return -1;
    }

    if(dma_result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Spill-back DMA completed with error: %s",
            doca_error_get_descr(dma_result));
        ret = spill_back_cleanup_failed_dma(ctx, data);
        rte_mempool_put(ctx->dma_task_data_pool, data);
        return ret;
    }

    if(data->meta.state == BLOCK_SPILLED_BACK) {
        ret = spill_back_complete_spill(ctx, data);
    } else if(data->meta.state == BLOCK_SPILLED_RETRIEVE) {
        ret = spill_back_complete_retrieve(ctx, data, peer_ip, push_cb, push_ctx);
    }

    rte_mempool_put(ctx->dma_task_data_pool, data);
    return ret;
}
