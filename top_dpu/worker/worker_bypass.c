#include "worker_bypass.h"

#include <doca_log.h>
#include <rte_ring.h>

#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "../block_counter/block_counter.h"
#include "../block_metadata.h"
#include "../analysis/analysis.h"
#include "../initialize/top_init.h"
#include "../mempool/mempool.h"
#include "../rnet/rnet.h"
#include "../spill_back/spill_back.h"
#include "../thread_msg.h"

DOCA_LOG_REGISTER(WORKER_BYPASS)

#define WORKER_BYPASS_IDLE_US 1000
#define WORKER_BYPASS_BLOCKED_US 1000
#define WORKER_BYPASS_DEFAULT_MAPPER_CALL_RATIO 1
#define WORKER_BYPASS_DEFAULT_READ_CALL_RATIO 1

static size_t
worker_bypass_block_total_size(const struct block_metadata_t *block_meta)
{
    return sizeof(struct block_metadata_t) + block_meta->size;
}

static int
worker_bypass_route_count(const top_ctx_t *ctx)
{
    if(ctx == NULL) {
        return 0;
    }

    if(ctx->worker_cnt > 0) {
        return ctx->worker_cnt;
    }

    return ctx->configured_worker_cnt;
}

static int
worker_bypass_block_is_local(const top_ctx_t *ctx, int rid)
{
    if(ctx == NULL) {
        return 0;
    }

    if(ctx->topology != NULL) {
        return topology_is_local_reducer(ctx->topology, rid);
    }

    return ((rid % 2 == 0) && (ctx->eid == 0)) ||
        ((rid % 2 == 1) && (ctx->eid == 1));
}

static const char *
worker_bypass_peer_ip_for_reducer(const top_ctx_t *ctx, int rid)
{
    if(ctx != NULL && ctx->topology != NULL) {
        return topology_peer_ip_for_reducer(ctx->topology, rid);
    }

    return NULL;
}

static int
worker_bypass_validate_block(top_ctx_t *ctx,
    const struct block_metadata_t *block_meta)
{
    size_t total_size;

    if(ctx == NULL || block_meta == NULL) {
        return -1;
    }

    if(ctx->config.mode != TOP_MODE_BYPASS) {
        DOCA_LOG_ERR("Bypass worker used in mode %d", ctx->config.mode);
        return -1;
    }

    if(block_meta->mid < 0 || block_meta->mid >= ctx->num_mapper ||
        block_meta->rid < 0 || block_meta->rid >= ctx->num_reducer) {
        DOCA_LOG_ERR("Invalid bypass block mid=%d rid=%d",
            block_meta->mid, block_meta->rid);
        return -1;
    }

    total_size = worker_bypass_block_total_size(block_meta);
    if(total_size > (size_t)ctx->config.block_size) {
        DOCA_LOG_ERR("Invalid bypass block total=%zu block_size=%zu",
            total_size, (size_t)ctx->config.block_size);
        return -1;
    }

    if(block_meta->size != (size_t)block_meta->num_kv * sizeof(kv_pair_t)) {
        DOCA_LOG_ERR("Inconsistent bypass block size=%zu num_kv=%d",
            block_meta->size, block_meta->num_kv);
        return -1;
    }

    return 0;
}

static struct block_metadata_t *
worker_bypass_heap_copy_block(top_ctx_t *ctx,
    const struct block_metadata_t *block_meta)
{
    struct block_metadata_t *copy;
    size_t total_size;

    if(ctx == NULL || block_meta == NULL) {
        return NULL;
    }

    total_size = worker_bypass_block_total_size(block_meta);
    if(total_size > (size_t)ctx->config.block_size) {
        return NULL;
    }

    copy = (struct block_metadata_t *)malloc((size_t)ctx->config.block_size);
    if(copy == NULL) {
        return NULL;
    }

    memcpy(copy, block_meta, total_size);
    return copy;
}

static struct dma_task_t *
worker_bypass_alloc_dma_task(top_ctx_t *ctx)
{
    struct dma_task_t *task = NULL;

    while(!ctx->force_quit) {
        if(rte_mempool_get(ctx->dma_task_pool, (void **)&task) == 0) {
            return task;
        }
        task = NULL;
        usleep(WORKER_BYPASS_BLOCKED_US);
    }

    return NULL;
}

static struct dma_task_data_t *
worker_bypass_alloc_dma_task_data(top_ctx_t *ctx)
{
    struct dma_task_data_t *data = NULL;

    while(!ctx->force_quit) {
        if(rte_mempool_get(ctx->dma_task_data_pool, (void **)&data) == 0) {
            return data;
        }
        data = NULL;
        usleep(WORKER_BYPASS_BLOCKED_US);
    }

    return NULL;
}

static struct block_metadata_t *
worker_bypass_alloc_wait_block(top_ctx_t *ctx)
{
    struct block_metadata_t *block_meta = NULL;

    while(block_meta == NULL && !ctx->force_quit) {
        block_meta = (struct block_metadata_t *)mempool_alloc(
            ctx->local_wait_buf_mempool);
        if(block_meta == NULL) {
            usleep(WORKER_BYPASS_BLOCKED_US);
        }
    }

    return block_meta;
}

static void *
worker_bypass_alloc_remote_read(top_ctx_t *ctx)
{
    void *remote_addr = NULL;

    while(remote_addr == NULL && !ctx->force_quit) {
        remote_addr = mempool_remote_alloc(ctx->remote_read_data_mempool);
        if(remote_addr == NULL) {
            usleep(WORKER_BYPASS_BLOCKED_US);
        }
    }

    return remote_addr;
}

static int
worker_bypass_enqueue_dma_task(top_ctx_t *ctx, struct dma_task_t *task)
{
    while(rte_ring_enqueue(ctx->dma_ring, task) != 0) {
        if(ctx->force_quit) {
            return -1;
        }
        usleep(WORKER_BYPASS_BLOCKED_US);
    }

    return 0;
}

static int
worker_bypass_submit_host_block(top_ctx_t *ctx,
    const struct block_metadata_t *src_block, int send_fin)
{
    struct block_metadata_t *dst_block;
    struct dma_task_t *task;
    struct dma_task_data_t *data;
    void *remote_addr;
    size_t total_size;

    if(ctx == NULL || src_block == NULL) {
        return -1;
    }

    total_size = worker_bypass_block_total_size(src_block);
    if(total_size > (size_t)ctx->config.block_size) {
        return -1;
    }

    dst_block = worker_bypass_alloc_wait_block(ctx);
    if(dst_block == NULL) {
        return -1;
    }

    memcpy(dst_block, src_block, total_size);
    dst_block->sid = ctx->sid;
    dst_block->mid = -1;
    dst_block->state = BLOCK_REMOTE_AGGREGATE_DUMP;
    dst_block->bid = block_counter_send_next(
        &(ctx->wait_send_counter[dst_block->rid]));
    dst_block->flag = BLOCK_META_FLAG_BYPASS;
    if(send_fin) {
        dst_block->flag |= BLOCK_META_FLAG_FIN;
    }

    remote_addr = worker_bypass_alloc_remote_read(ctx);
    if(remote_addr == NULL) {
        mempool_free(ctx->local_wait_buf_mempool, dst_block);
        return -1;
    }

    data = worker_bypass_alloc_dma_task_data(ctx);
    if(data == NULL) {
        mempool_remote_free(ctx->remote_read_data_mempool, remote_addr);
        mempool_free(ctx->local_wait_buf_mempool, dst_block);
        return -1;
    }

    task = worker_bypass_alloc_dma_task(ctx);
    if(task == NULL) {
        rte_mempool_put(ctx->dma_task_data_pool, data);
        mempool_remote_free(ctx->remote_read_data_mempool, remote_addr);
        mempool_free(ctx->local_wait_buf_mempool, dst_block);
        return -1;
    }

    memset(data, 0, sizeof(*data));
    data->addr = dst_block;
    data->remote_addr = remote_addr;
    memcpy(&(data->meta), dst_block, sizeof(data->meta));

    memset(task, 0, sizeof(*task));
    task->direction = DMA_TASK_DPU_TO_HOST;
    task->src_addr = dst_block;
    task->dst_addr = remote_addr;
    task->size = total_size;
    task->src_mmap = ctx->local_wait_buf_mmap;
    task->dst_mmap = ctx->read_data_mmap;
    task->data = data;

    if(worker_bypass_enqueue_dma_task(ctx, task) < 0) {
        rte_mempool_put(ctx->dma_task_pool, task);
        rte_mempool_put(ctx->dma_task_data_pool, data);
        mempool_remote_free(ctx->remote_read_data_mempool, remote_addr);
        mempool_free(ctx->local_wait_buf_mempool, dst_block);
        return -1;
    }

    return 0;
}

static int
worker_bypass_enqueue_read_block(top_ctx_t *ctx,
    struct block_metadata_t *block_meta)
{
    int ring_id;
    int route_count;

    route_count = worker_bypass_route_count(ctx);
    if(route_count <= 0) {
        return -1;
    }

    ring_id = block_meta->rid % route_count;
    if(ring_id < 0 || ring_id >= MAX_WORKER_LCORE ||
        ctx->read_aggr_ring[ring_id] == NULL) {
        return -1;
    }

    while(rte_ring_enqueue(ctx->read_aggr_ring[ring_id], block_meta) != 0) {
        if(ctx->force_quit) {
            return -1;
        }
        usleep(WORKER_BYPASS_BLOCKED_US);
    }

    top_analysis_log_block_event(ctx, "queued_local", block_meta);

    return 0;
}

static int
worker_bypass_send_remote_block(top_ctx_t *ctx,
    struct block_metadata_t *block_meta)
{
    const char *peer_ip;
    size_t total_size;
    int ret;

    peer_ip = worker_bypass_peer_ip_for_reducer(ctx, block_meta->rid);
    if(peer_ip == NULL) {
        DOCA_LOG_ERR("Bypass remote block has no peer_ip mid=%d rid=%d bid=%d",
            block_meta->mid, block_meta->rid, block_meta->bid);
        return -1;
    }

    total_size = worker_bypass_block_total_size(block_meta);
    if(total_size > (size_t)ctx->config.block_size) {
        DOCA_LOG_ERR("Bypass block total=%zu exceeds block_size=%" PRIu64,
            total_size, ctx->config.block_size);
        return -1;
    }

    if(spill_back_enabled(ctx)) {
        return spill_back_push_or_spill(ctx, peer_ip, block_meta,
            top_mapper_rnet_push_cb, NULL);
    }

    while(!ctx->force_quit) {
        ret = rnet_push(peer_ip,
                        block_meta->mid, block_meta->rid, block_meta->bid,
                        block_meta, total_size,
                        0,
                        top_mapper_rnet_push_cb, NULL);
        if(ret == 0) {
            top_analysis_log_block_event(ctx, "queued_remote", block_meta);
            free(block_meta);
            return 0;
        }

        if(ret == ENOSPC || ret == ENOMEM) {
            usleep(WORKER_BYPASS_BLOCKED_US);
            continue;
        }

        DOCA_LOG_ERR("Bypass RNET push failed ret=%d mid=%d rid=%d bid=%d",
            ret, block_meta->mid, block_meta->rid, block_meta->bid);
        return -1;
    }

    return -1;
}

static int
worker_bypass_mapper_loop(top_ctx_t *ctx, int worker_id)
{
    struct block_metadata_t *block_meta;

    (void)worker_id;

    block_meta = NULL;
    if(rte_ring_dequeue(ctx->work_ring, (void **)&block_meta) != 0) {
        return -1;
    }

    if(worker_bypass_process_block(ctx, worker_id, block_meta) < 0) {
        DOCA_LOG_ERR("Bypass worker %d failed to process mapper block",
            worker_id);
        return -1;
    }

    return 0;
}

static int
worker_bypass_read_loop(top_ctx_t *ctx, int worker_id)
{
    struct block_metadata_t *block_meta;
    int flow_done;
    int reducer_done;
    int mid;
    int rid;

    if(worker_id < 0 || worker_id >= MAX_WORKER_LCORE ||
        ctx->read_aggr_ring[worker_id] == NULL) {
        return -1;
    }

    block_meta = NULL;
    if(rte_ring_dequeue(ctx->read_aggr_ring[worker_id],
        (void **)&block_meta) != 0) {
        return -1;
    }

    if(worker_bypass_validate_block(ctx, block_meta) < 0) {
        free(block_meta);
        return -1;
    }

    mid = block_meta->mid;
    rid = block_meta->rid;
    flow_done = 0;
    reducer_done = 0;

    if(block_meta->flag & BLOCK_META_FLAG_FIN) {
        block_counter_recv_set(&(ctx->read_recv_counter[mid][rid]),
            block_meta->bid);
    }

    flow_done = block_counter_recv_register(&(ctx->read_recv_counter[mid][rid]));
    if(flow_done) {
        int completed = __atomic_add_fetch(&(ctx->read_completed_flows[rid]), 1,
            __ATOMIC_SEQ_CST);
        reducer_done = (completed == ctx->num_mapper);
    }

    if(worker_bypass_submit_host_block(ctx, block_meta, reducer_done) < 0) {
        free(block_meta);
        return -1;
    }

    free(block_meta);

    if(flow_done) {
        DOCA_LOG_INFO("Bypass worker %d: mapper stream complete mid=%d rid=%d",
            worker_id, mid, rid);
        if(reducer_done) {
            __atomic_store_n(&(ctx->read_completed_flows[rid]), 0,
                __ATOMIC_SEQ_CST);
            DOCA_LOG_INFO("Bypass worker %d: all mapper streams received for rid=%d",
                worker_id, rid);
        }
    }

    return 0;
}

static int
worker_bypass_normalize_ratio(int ratio, int fallback)
{
    return (ratio > 0) ? ratio : fallback;
}

int
worker_bypass_process_block(top_ctx_t *ctx, int worker_id,
    struct block_metadata_t *block_meta)
{
    struct block_metadata_t *out_block;

    (void)worker_id;

    if(worker_bypass_validate_block(ctx, block_meta) < 0) {
        if(ctx != NULL && ctx->local_write_buf_mempool != NULL &&
            block_meta != NULL) {
            mempool_free(ctx->local_write_buf_mempool, block_meta);
        }
        return -1;
    }

    out_block = worker_bypass_heap_copy_block(ctx, block_meta);
    mempool_free(ctx->local_write_buf_mempool, block_meta);
    if(out_block == NULL) {
        return -1;
    }

    out_block->sid = ctx->sid;
    out_block->state = BLOCK_TRANSFERRED;
    /*
     * Keep the original host flow bid and FIN flag intact.
     * The host mapper assigns sequential bids per (mid,rid) flow
     * with FIN on the last block, guaranteeing the read-side
     * read_recv_counter sees the correct total regardless of
     * DMA reordering or multi-worker pickup order.
     * The per-reducer host-visible bid is assigned later in
     * worker_bypass_submit_host_block via wait_send_counter[rid].
     */
    out_block->flag &= BLOCK_META_FLAG_FIN;
    top_analysis_log_block_event(ctx, "dpu_produced", out_block);

    if(worker_bypass_block_is_local(ctx, out_block->rid)) {
        DOCA_LOG_DBG("Bypass worker %d: local DPU->DPU block mid=%d rid=%d bid=%d",
            worker_id, out_block->mid, out_block->rid, out_block->bid);
        if(worker_bypass_enqueue_read_block(ctx, out_block) < 0) {
            free(out_block);
            return -1;
        }
        return 0;
    }

    DOCA_LOG_DBG("Bypass worker %d: remote DPU->DPU block mid=%d rid=%d bid=%d",
        worker_id, out_block->mid, out_block->rid, out_block->bid);
    if(worker_bypass_send_remote_block(ctx, out_block) < 0) {
        free(out_block);
        return -1;
    }

    return 0;
}

int
worker_bypass_run(top_ctx_t *ctx, int worker_id)
{
    int mapper_calls;
    int read_calls;
    int did_work;

    if(ctx == NULL || ctx->work_ring == NULL ||
        worker_id < 0 || worker_id >= MAX_WORKER_LCORE) {
        return -1;
    }

    mapper_calls = worker_bypass_normalize_ratio(
        ctx->config.worker_mapper_call_ratio,
        WORKER_BYPASS_DEFAULT_MAPPER_CALL_RATIO);
    read_calls = worker_bypass_normalize_ratio(
        ctx->config.worker_read_aggr_call_ratio,
        WORKER_BYPASS_DEFAULT_READ_CALL_RATIO);

    sem_wait(&(ctx->worker_all_started));
    sem_post(&(ctx->worker_all_started));

    DOCA_LOG_INFO("Bypass worker %d started with mapper:read ratio %d:%d",
        worker_id, mapper_calls, read_calls);

    while(!ctx->force_quit) {
        did_work = 0;

        for(int i = 0; i < mapper_calls && !ctx->force_quit; ++i) {
            if(worker_bypass_mapper_loop(ctx, worker_id) == 0) {
                did_work = 1;
            }
        }

        for(int i = 0; i < read_calls && !ctx->force_quit; ++i) {
            if(worker_bypass_read_loop(ctx, worker_id) == 0) {
                did_work = 1;
            }
        }

        if(!did_work) {
            usleep(WORKER_BYPASS_IDLE_US);
        }
    }

    return 0;
}

int
worker_bypass_run_arg(void *arg)
{
    struct worker_bypass_args *worker_args;

    if(arg == NULL) {
        return -1;
    }

    worker_args = (struct worker_bypass_args *)arg;
    return worker_bypass_run(worker_args->ctx, worker_args->worker_id);
}
