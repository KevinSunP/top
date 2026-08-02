#include "worker_sort.h"

#include <doca_log.h>
#include <rte_ring.h>

#include <errno.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "../block_counter/block_counter.h"
#include "../block_metadata.h"
#include "../analysis/analysis.h"
#include "../initialize/top_init.h"
#include "../kv_pair/kv_pair.h"
#include "../mempool/mempool.h"
#include "../rnet/rnet.h"
#include "../sorter/sorter_array.h"
#include "../sorter/timsort.h"
#include "../spill_back/spill_back.h"
#include "../thread_msg.h"

DOCA_LOG_REGISTER(WORKER_SORT)

#define WORKER_SORT_IDLE_US 1000
#define WORKER_SORT_BLOCKED_US 1000
#define WORKER_SORT_DEFAULT_MAPPER_CALL_RATIO 3
#define WORKER_SORT_DEFAULT_READ_CALL_RATIO 1

static size_t
worker_sort_block_total_size(const struct block_metadata_t *block_meta)
{
    return sizeof(struct block_metadata_t) + block_meta->size;
}

static int
worker_sort_route_count(const top_ctx_t *ctx)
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
worker_sort_block_is_local(const top_ctx_t *ctx, int rid)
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
worker_sort_peer_ip_for_reducer(const top_ctx_t *ctx, int rid)
{
    if(ctx != NULL && ctx->topology != NULL) {
        return topology_peer_ip_for_reducer(ctx->topology, rid);
    }

    return NULL;
}

static int
worker_sort_validate_block(top_ctx_t *ctx,
    const struct block_metadata_t *block_meta)
{
    size_t total_size;

    if(ctx == NULL || block_meta == NULL) {
        return -1;
    }

    if(block_meta->mid < 0 || block_meta->mid >= ctx->num_mapper ||
        block_meta->rid < 0 || block_meta->rid >= ctx->num_reducer) {
        DOCA_LOG_ERR("Invalid sort block mid=%d rid=%d",
            block_meta->mid, block_meta->rid);
        return -1;
    }

    total_size = worker_sort_block_total_size(block_meta);
    if(total_size > (size_t)ctx->config.block_size) {
        DOCA_LOG_ERR("Invalid sort block total=%zu block_size=%zu",
            total_size, (size_t)ctx->config.block_size);
        return -1;
    }

    if(block_meta->size != (size_t)block_meta->num_kv * sizeof(kv_pair_t)) {
        DOCA_LOG_ERR("Inconsistent sort block size=%zu num_kv=%d",
            block_meta->size, block_meta->num_kv);
        return -1;
    }

    return 0;
}

static struct dma_task_t *
worker_sort_alloc_dma_task(top_ctx_t *ctx)
{
    struct dma_task_t *task = NULL;

    while(!ctx->force_quit) {
        if(rte_mempool_get(ctx->dma_task_pool, (void **)&task) == 0) {
            return task;
        }
        task = NULL;
        usleep(WORKER_SORT_BLOCKED_US);
    }

    return NULL;
}

static struct dma_task_data_t *
worker_sort_alloc_dma_task_data(top_ctx_t *ctx)
{
    struct dma_task_data_t *data = NULL;

    while(!ctx->force_quit) {
        if(rte_mempool_get(ctx->dma_task_data_pool, (void **)&data) == 0) {
            return data;
        }
        data = NULL;
        usleep(WORKER_SORT_BLOCKED_US);
    }

    return NULL;
}

static struct block_metadata_t *
worker_sort_alloc_wait_block(top_ctx_t *ctx)
{
    struct block_metadata_t *block_meta = NULL;

    while(block_meta == NULL && !ctx->force_quit) {
        block_meta = (struct block_metadata_t *)mempool_alloc(
            ctx->local_wait_buf_mempool);
        if(block_meta == NULL) {
            usleep(WORKER_SORT_BLOCKED_US);
        }
    }

    return block_meta;
}

static void *
worker_sort_alloc_remote_read(top_ctx_t *ctx)
{
    void *remote_addr = NULL;

    while(remote_addr == NULL && !ctx->force_quit) {
        remote_addr = mempool_remote_alloc(ctx->remote_read_data_mempool);
        if(remote_addr == NULL) {
            usleep(WORKER_SORT_BLOCKED_US);
        }
    }

    return remote_addr;
}

static int
worker_sort_enqueue_dma_task(top_ctx_t *ctx, struct dma_task_t *task)
{
    while(rte_ring_enqueue(ctx->dma_ring, task) != 0) {
        if(ctx->force_quit) {
            return -1;
        }
        usleep(WORKER_SORT_BLOCKED_US);
    }

    return 0;
}

static struct block_metadata_t *
worker_sort_alloc_heap_block(top_ctx_t *ctx)
{
    return (struct block_metadata_t *)malloc((size_t)ctx->config.block_size);
}

static struct block_metadata_t *
worker_sort_create_block(top_ctx_t *ctx, int mid, int rid, int bid,
    uint32_t flag, const kv_pair_t *src, int num_kv)
{
    struct block_metadata_t *block_meta;
    size_t size;

    if(ctx == NULL || num_kv < 0) {
        return NULL;
    }

    size = (size_t)num_kv * sizeof(kv_pair_t);
    if(sizeof(struct block_metadata_t) + size > (size_t)ctx->config.block_size) {
        return NULL;
    }

    block_meta = worker_sort_alloc_heap_block(ctx);
    if(block_meta == NULL) {
        return NULL;
    }

    block_meta->sid = ctx->sid;
    block_meta->mid = mid;
    block_meta->rid = rid;
    block_meta->size = size;
    block_meta->num_kv = num_kv;
    block_meta->state = BLOCK_TRANSFERRED;
    block_meta->bid = bid;
    block_meta->flag = flag;

    if(num_kv > 0 && src != NULL) {
        memcpy(block_meta + 1, src, size);
    }

    return block_meta;
}

static int
worker_sort_send_reserved(const char *peer_ip,
    struct block_metadata_t *block_meta)
{
    size_t total_size;

    if(peer_ip == NULL || block_meta == NULL) {
        return EINVAL;
    }

    total_size = worker_sort_block_total_size(block_meta);

    return rnet_push(peer_ip,
                     block_meta->mid, block_meta->rid, block_meta->bid,
                     block_meta, total_size,
                     0,
                     top_mapper_rnet_push_cb, NULL);
}

static int
worker_sort_send_remote_or_spill(top_ctx_t *ctx, const char *peer_ip,
    struct block_metadata_t *block_meta)
{
    size_t total_size;
    int ret;

    if(ctx == NULL || peer_ip == NULL || block_meta == NULL) {
        return -1;
    }

    total_size = worker_sort_block_total_size(block_meta);
    if(total_size > (size_t)ctx->config.block_size) {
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
            usleep(WORKER_SORT_BLOCKED_US);
            continue;
        }

        DOCA_LOG_ERR("Sort RNET push failed ret=%d mid=%d rid=%d bid=%d",
            ret, block_meta->mid, block_meta->rid, block_meta->bid);
        return -1;
    }

    return -1;
}

static int
worker_sort_enqueue_read_block(top_ctx_t *ctx,
    struct block_metadata_t *block_meta)
{
    int ring_id;
    int route_count;

    route_count = worker_sort_route_count(ctx);
    if(route_count <= 0) {
        DOCA_LOG_ERR("No worker route count available for sort read block");
        return -1;
    }

    ring_id = block_meta->rid % route_count;
    if(ring_id < 0 || ring_id >= MAX_WORKER_LCORE ||
        ctx->read_aggr_ring[ring_id] == NULL) {
        DOCA_LOG_ERR("Invalid sort read ring id %d", ring_id);
        return -1;
    }

    while(rte_ring_enqueue(ctx->read_aggr_ring[ring_id], block_meta) != 0) {
        if(ctx->force_quit) {
            return -1;
        }
        usleep(WORKER_SORT_BLOCKED_US);
    }

    top_analysis_log_block_event(ctx, "queued_local", block_meta);

    return 0;
}

static int
worker_sort_route_local_pair(top_ctx_t *ctx,
    struct block_metadata_t *result_block,
    struct block_metadata_t *bypass_block)
{
    if(worker_sort_enqueue_read_block(ctx, result_block) < 0) {
        return -1;
    }

    if(worker_sort_enqueue_read_block(ctx, bypass_block) < 0) {
        return -1;
    }

    return 0;
}

static int
worker_sort_try_remote_pair_first_pass(top_ctx_t *ctx, const char *peer_ip,
    struct block_metadata_t *result_block,
    struct block_metadata_t *bypass_block)
{
    int ret;

    ret = worker_sort_send_reserved(peer_ip, result_block);
    if(ret != 0) {
        if(ret == ENOSPC || ret == ENOMEM) {
            return 1;
        }
        return -1;
    }
    top_analysis_log_block_event(ctx, "dpu_produced", result_block);
    top_analysis_log_block_event(ctx, "queued_remote", result_block);
    free(result_block);

    ret = worker_sort_send_reserved(peer_ip, bypass_block);
    if(ret == 0) {
        top_analysis_log_block_event(ctx, "dpu_produced", bypass_block);
        top_analysis_log_block_event(ctx, "queued_remote", bypass_block);
        free(bypass_block);
        return 0;
    }

    if(ret == ENOSPC || ret == ENOMEM) {
        top_analysis_log_block_event(ctx, "dpu_produced", bypass_block);
        return worker_sort_send_remote_or_spill(ctx, peer_ip, bypass_block);
    }

    return -1;
}

static void
worker_sort_merge_runs(kv_pair_t *dst,
    const kv_pair_t *left, int left_count,
    const kv_pair_t *right, int right_count)
{
    int l = 0;
    int r = 0;
    int out = 0;

    while(l < left_count && r < right_count) {
        if(left[l].key <= right[r].key) {
            dst[out++] = left[l++];
        } else {
            dst[out++] = right[r++];
        }
    }

    while(l < left_count) {
        dst[out++] = left[l++];
    }
    while(r < right_count) {
        dst[out++] = right[r++];
    }
}

static void
worker_sort_reset_read_counters(top_ctx_t *ctx, int rid)
{
    if(ctx == NULL || rid < 0 || rid >= ctx->num_reducer) {
        return;
    }

    for(int mid = 0; mid < ctx->num_mapper; ++mid) {
        block_counter_recv_reset(&(ctx->read_recv_counter[mid][rid]));
    }
    ctx->read_completed_flows[rid] = 0;
}

static int
worker_sort_submit_host_block(top_ctx_t *ctx,
    struct block_metadata_t *block_meta)
{
    struct dma_task_t *task;
    struct dma_task_data_t *data;
    void *remote_addr;
    size_t total_size;

    total_size = worker_sort_block_total_size(block_meta);
    remote_addr = worker_sort_alloc_remote_read(ctx);
    if(remote_addr == NULL) {
        return -1;
    }

    data = worker_sort_alloc_dma_task_data(ctx);
    if(data == NULL) {
        mempool_remote_free(ctx->remote_read_data_mempool, remote_addr);
        return -1;
    }

    task = worker_sort_alloc_dma_task(ctx);
    if(task == NULL) {
        rte_mempool_put(ctx->dma_task_data_pool, data);
        mempool_remote_free(ctx->remote_read_data_mempool, remote_addr);
        return -1;
    }

    memset(data, 0, sizeof(*data));
    data->addr = block_meta;
    data->remote_addr = remote_addr;
    memcpy(&(data->meta), block_meta, sizeof(data->meta));

    memset(task, 0, sizeof(*task));
    task->direction = DMA_TASK_DPU_TO_HOST;
    task->src_addr = block_meta;
    task->dst_addr = remote_addr;
    task->size = total_size;
    task->src_mmap = ctx->local_wait_buf_mmap;
    task->dst_mmap = ctx->read_data_mmap;
    task->data = data;

    if(worker_sort_enqueue_dma_task(ctx, task) < 0) {
        rte_mempool_put(ctx->dma_task_pool, task);
        rte_mempool_put(ctx->dma_task_data_pool, data);
        mempool_remote_free(ctx->remote_read_data_mempool, remote_addr);
        return -1;
    }

    return 0;
}

static int
worker_sort_forward_bypass_to_host(top_ctx_t *ctx,
    const struct block_metadata_t *src_block)
{
    struct block_metadata_t *dst_block;
    size_t total_size;

    if(ctx == NULL || src_block == NULL) {
        return -1;
    }

    total_size = worker_sort_block_total_size(src_block);
    if(total_size > (size_t)ctx->config.block_size) {
        return -1;
    }

    dst_block = worker_sort_alloc_wait_block(ctx);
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

    if(worker_sort_submit_host_block(ctx, dst_block) < 0) {
        mempool_free(ctx->local_wait_buf_mempool, dst_block);
        return -1;
    }

    return 0;
}

static int
worker_sort_emit_empty_fin(top_ctx_t *ctx, int rid)
{
    struct block_metadata_t *block_meta;

    block_meta = worker_sort_alloc_wait_block(ctx);
    if(block_meta == NULL) {
        return -1;
    }

    block_meta->sid = ctx->sid;
    block_meta->mid = -1;
    block_meta->rid = rid;
    block_meta->size = 0;
    block_meta->num_kv = 0;
    block_meta->state = BLOCK_REMOTE_AGGREGATE_DUMP;
    block_meta->bid = block_counter_send_next(&(ctx->wait_send_counter[rid]));
    block_meta->flag = BLOCK_META_FLAG_FIN;

    if(worker_sort_submit_host_block(ctx, block_meta) < 0) {
        mempool_free(ctx->local_wait_buf_mempool, block_meta);
        return -1;
    }

    return 0;
}

static int
worker_sort_emit_sorted_result(top_ctx_t *ctx, int rid,
    kv_pair_t *sorted, size_t count)
{
    struct block_metadata_t *block_meta;
    kv_pair_t *out;
    size_t offset = 0;
    size_t chunk_kv;
    int final_block;

    if(ctx->max_kv_per_block == 0) {
        return -1;
    }

    if(count == 0) {
        return worker_sort_emit_empty_fin(ctx, rid);
    }

    while(offset < count && !ctx->force_quit) {
        chunk_kv = count - offset;
        if(chunk_kv > ctx->max_kv_per_block) {
            chunk_kv = ctx->max_kv_per_block;
        }

        if(chunk_kv > (size_t)INT_MAX) {
            return -1;
        }

        block_meta = worker_sort_alloc_wait_block(ctx);
        if(block_meta == NULL) {
            return -1;
        }

        block_meta->sid = ctx->sid;
        block_meta->mid = -1;
        block_meta->rid = rid;
        block_meta->size = chunk_kv * sizeof(kv_pair_t);
        block_meta->num_kv = (int)chunk_kv;
        block_meta->state = BLOCK_REMOTE_AGGREGATE_DUMP;
        block_meta->bid = block_counter_send_next(&(ctx->wait_send_counter[rid]));
        block_meta->flag = 0;

        final_block = (offset + chunk_kv == count);
        if(final_block) {
            block_meta->flag |= BLOCK_META_FLAG_FIN;
        }

        out = (kv_pair_t *)(block_meta + 1);
        memcpy(out, sorted + offset, block_meta->size);

        if(worker_sort_submit_host_block(ctx, block_meta) < 0) {
            mempool_free(ctx->local_wait_buf_mempool, block_meta);
            return -1;
        }

        offset += chunk_kv;
    }

    return (offset == count) ? 0 : -1;
}

static int
worker_sort_dump_reducer(top_ctx_t *ctx, int rid)
{
    kv_pair_t *sorted;
    size_t count = 0;
    int ret;

    sorted = sorter_array_dump(ctx->read_sorter, rid, &count);
    if(sorted == NULL && count != 0) {
        return -1;
    }

    ret = worker_sort_emit_sorted_result(ctx, rid, sorted, count);
    free(sorted);
    if(ret == 0) {
        worker_sort_reset_read_counters(ctx, rid);
    }

    return ret;
}

int
worker_sort_process_block(top_ctx_t *ctx, int worker_id,
    struct block_metadata_t *block_meta)
{
    kv_pair_t *kv_arr;
    struct block_metadata_t *result_block;
    struct block_metadata_t *bypass_block;
    struct block_metadata_t *merged_block;
    struct block_metadata_t *empty_bypass_block;
    const char *peer_ip;
    int compute_kv;
    int bypass_kv;
    int result_bid;
    int bypass_bid;
    int input_num_kv;
    int input_mid;
    int input_rid;
    int ret;
    uint32_t bypass_flag;

    (void)worker_id;

    if(worker_sort_validate_block(ctx, block_meta) < 0 ||
        ctx->config.mode != TOP_MODE_SORT) {
        if(ctx != NULL && ctx->local_write_buf_mempool != NULL &&
            block_meta != NULL) {
            mempool_free(ctx->local_write_buf_mempool, block_meta);
        }
        return -1;
    }

    if(block_meta->bid < 0 || block_meta->bid > (INT_MAX - 1) / 2) {
        mempool_free(ctx->local_write_buf_mempool, block_meta);
        return -1;
    }

    kv_arr = (kv_pair_t *)(block_meta + 1);
    input_num_kv = block_meta->num_kv;
    input_mid = block_meta->mid;
    input_rid = block_meta->rid;
    compute_kv = (int)((double)input_num_kv * ctx->config.computation_ratio);
    if(compute_kv < 0) {
        compute_kv = 0;
    }
    if(compute_kv > input_num_kv) {
        compute_kv = input_num_kv;
    }
    bypass_kv = input_num_kv - compute_kv;

    if(compute_kv > 0 && sorter_sort_block(kv_arr, (size_t)compute_kv) < 0) {
        mempool_free(ctx->local_write_buf_mempool, block_meta);
        return -1;
    }

    result_bid = block_meta->bid * 2;
    bypass_bid = result_bid + 1;
    bypass_flag = BLOCK_META_FLAG_BYPASS;
    if(block_meta->flag & BLOCK_META_FLAG_FIN) {
        bypass_flag |= BLOCK_META_FLAG_FIN;
    }

    result_block = worker_sort_create_block(ctx, input_mid, input_rid,
        result_bid, 0, kv_arr, compute_kv);
    bypass_block = worker_sort_create_block(ctx, input_mid, input_rid,
        bypass_bid, bypass_flag, kv_arr + compute_kv, bypass_kv);
    if(result_block == NULL || bypass_block == NULL) {
        free(result_block);
        free(bypass_block);
        mempool_free(ctx->local_write_buf_mempool, block_meta);
        return -1;
    }

    peer_ip = worker_sort_peer_ip_for_reducer(ctx, input_rid);
    if(worker_sort_block_is_local(ctx, result_block->rid)) {
        top_analysis_log_block_event(ctx, "dpu_produced", result_block);
        top_analysis_log_block_event(ctx, "dpu_produced", bypass_block);
        if(worker_sort_route_local_pair(ctx, result_block, bypass_block) < 0) {
            free(result_block);
            free(bypass_block);
            mempool_free(ctx->local_write_buf_mempool, block_meta);
            return -1;
        }
        mempool_free(ctx->local_write_buf_mempool, block_meta);
        return 0;
    }

    if(peer_ip == NULL) {
        free(result_block);
        free(bypass_block);
        mempool_free(ctx->local_write_buf_mempool, block_meta);
        return -1;
    }

    ret = worker_sort_try_remote_pair_first_pass(ctx, peer_ip,
        result_block, bypass_block);
    if(ret == 0) {
        mempool_free(ctx->local_write_buf_mempool, block_meta);
        return 0;
    }
    if(ret < 0) {
        free(result_block);
        free(bypass_block);
        mempool_free(ctx->local_write_buf_mempool, block_meta);
        return -1;
    }

    if(bypass_kv > 0 && sorter_sort_block(kv_arr + compute_kv,
        (size_t)bypass_kv) < 0) {
        free(result_block);
        free(bypass_block);
        mempool_free(ctx->local_write_buf_mempool, block_meta);
        return -1;
    }

    merged_block = worker_sort_create_block(ctx, result_block->mid, result_block->rid,
        result_bid, 0, NULL, input_num_kv);
    empty_bypass_block = worker_sort_create_block(ctx, result_block->mid, result_block->rid,
        bypass_bid, bypass_flag, NULL, 0);
    free(result_block);
    free(bypass_block);
    if(merged_block == NULL || empty_bypass_block == NULL) {
        free(merged_block);
        free(empty_bypass_block);
        mempool_free(ctx->local_write_buf_mempool, block_meta);
        return -1;
    }

    if(input_num_kv > 0) {
        worker_sort_merge_runs((kv_pair_t *)(merged_block + 1),
            kv_arr, compute_kv, kv_arr + compute_kv, bypass_kv);
    }
    mempool_free(ctx->local_write_buf_mempool, block_meta);
    top_analysis_log_block_event(ctx, "dpu_produced", merged_block);
    top_analysis_log_block_event(ctx, "dpu_produced", empty_bypass_block);
    if(worker_sort_send_remote_or_spill(ctx, peer_ip, merged_block) < 0) {
        free(merged_block);
        free(empty_bypass_block);
        return -1;
    }

    if(worker_sort_send_remote_or_spill(ctx, peer_ip, empty_bypass_block) < 0) {
        free(empty_bypass_block);
        return -1;
    }

    return 0;
}

int
worker_sort_process_read_block(top_ctx_t *ctx, int worker_id,
    struct block_metadata_t *block_meta)
{
    kv_pair_t *kv_arr;
    int flow_done;
    int reducer_done;
    int mid;
    int rid;

    if(worker_sort_validate_block(ctx, block_meta) < 0 ||
        ctx->config.mode != TOP_MODE_SORT) {
        if(block_meta != NULL) {
            free(block_meta);
        }
        return -1;
    }

    if(ctx->read_sorter == NULL) {
        DOCA_LOG_ERR("Read sorter is not initialized");
        free(block_meta);
        return -1;
    }

    mid = block_meta->mid;
    rid = block_meta->rid;
    flow_done = 0;
    reducer_done = 0;

    if(worker_sort_route_count(ctx) > 0 &&
        (worker_id % worker_sort_route_count(ctx)) !=
        (rid % worker_sort_route_count(ctx))) {
        DOCA_LOG_ERR("Sort read task rid %d routed to worker %d",
            rid, worker_id);
    }

    if(block_meta->flag & BLOCK_META_FLAG_FIN) {
        block_counter_recv_set(&(ctx->read_recv_counter[mid][rid]),
            block_meta->bid);
    }

    if(block_meta->flag & BLOCK_META_FLAG_BYPASS) {
        if(worker_sort_forward_bypass_to_host(ctx, block_meta) < 0) {
            free(block_meta);
            return -1;
        }
        free(block_meta);
    } else {
        kv_arr = (kv_pair_t *)(block_meta + 1);
        if(block_meta->num_kv > 0 &&
            sorter_array_insert_sorted(ctx->read_sorter, rid, kv_arr,
                (size_t)block_meta->num_kv) < 0) {
            free(block_meta);
            return -1;
        }
        free(block_meta);
    }

    flow_done = block_counter_recv_register(&(ctx->read_recv_counter[mid][rid]));
    if(flow_done) {
        ++ctx->read_completed_flows[rid];
        reducer_done = (ctx->read_completed_flows[rid] == ctx->num_mapper);
        if(reducer_done) {
            DOCA_LOG_INFO("Sort worker %d: all mapper streams received for rid=%d",
                worker_id, rid);
        }
    }

    if(reducer_done) {
        DOCA_LOG_INFO("Sort worker %d: reducer input complete for rid=%d, dumping sorted result",
            worker_id, rid);
        return worker_sort_dump_reducer(ctx, rid);
    }

    return 0;
}

static int
worker_sort_mapper_loop(top_ctx_t *ctx, int worker_id)
{
    struct block_metadata_t *block_meta;

    block_meta = NULL;
    if(rte_ring_dequeue(ctx->work_ring, (void **)&block_meta) != 0) {
        return -1;
    }

    if(worker_sort_process_block(ctx, worker_id, block_meta) < 0) {
        DOCA_LOG_ERR("Failed to process sort mapper block in worker %d",
            worker_id);
        return -1;
    }

    return 0;
}

static int
worker_sort_read_loop(top_ctx_t *ctx, int worker_id)
{
    struct block_metadata_t *block_meta;

    if(worker_id < 0 || worker_id >= MAX_WORKER_LCORE ||
        ctx->read_aggr_ring[worker_id] == NULL) {
        return -1;
    }

    block_meta = NULL;
    if(rte_ring_dequeue(ctx->read_aggr_ring[worker_id],
        (void **)&block_meta) != 0) {
        return -1;
    }

    if(worker_sort_process_read_block(ctx, worker_id, block_meta) < 0) {
        DOCA_LOG_ERR("Failed to process sort read block in worker %d",
            worker_id);
        return -1;
    }

    return 0;
}

static int
worker_sort_normalize_ratio(int ratio, int fallback)
{
    return (ratio > 0) ? ratio : fallback;
}

int
worker_sort_run_with_ratio(top_ctx_t *ctx, int worker_id,
    int mapper_call_ratio, int read_sort_call_ratio)
{
    int mapper_calls;
    int read_calls;
    int did_work;

    if(ctx == NULL || ctx->work_ring == NULL ||
        worker_id < 0 || worker_id >= MAX_WORKER_LCORE) {
        return -1;
    }

    mapper_calls = worker_sort_normalize_ratio(mapper_call_ratio,
        WORKER_SORT_DEFAULT_MAPPER_CALL_RATIO);
    read_calls = worker_sort_normalize_ratio(read_sort_call_ratio,
        WORKER_SORT_DEFAULT_READ_CALL_RATIO);

    sem_wait(&(ctx->worker_all_started));
    sem_post(&(ctx->worker_all_started));

    DOCA_LOG_INFO("Sort worker %d started with mapper:read ratio %d:%d",
        worker_id, mapper_calls, read_calls);

    while(!ctx->force_quit) {
        did_work = 0;

        for(int i = 0; i < mapper_calls && !ctx->force_quit; ++i) {
            if(worker_sort_mapper_loop(ctx, worker_id) == 0) {
                did_work = 1;
            }
        }

        for(int i = 0; i < read_calls && !ctx->force_quit; ++i) {
            if(worker_sort_read_loop(ctx, worker_id) == 0) {
                did_work = 1;
            }
        }

        if(!did_work) {
            usleep(WORKER_SORT_IDLE_US);
        }
    }

    return 0;
}

int
worker_sort_run(top_ctx_t *ctx, int worker_id)
{
    int mapper_call_ratio;
    int read_call_ratio;

    if(ctx == NULL) {
        return -1;
    }

    mapper_call_ratio = worker_sort_normalize_ratio(
        ctx->config.worker_mapper_call_ratio,
        WORKER_SORT_DEFAULT_MAPPER_CALL_RATIO);
    read_call_ratio = worker_sort_normalize_ratio(
        ctx->config.worker_read_aggr_call_ratio,
        WORKER_SORT_DEFAULT_READ_CALL_RATIO);

    return worker_sort_run_with_ratio(ctx, worker_id,
        mapper_call_ratio, read_call_ratio);
}

int
worker_sort_run_arg(void *arg)
{
    struct worker_sort_args *worker_args;

    if(arg == NULL) {
        return -1;
    }

    worker_args = (struct worker_sort_args *)arg;
    return worker_sort_run_with_ratio(worker_args->ctx,
        worker_args->worker_id, worker_args->mapper_call_ratio,
        worker_args->read_sort_call_ratio);
}
