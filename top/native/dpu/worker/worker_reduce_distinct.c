#include <worker/worker_reduce_distinct.h>

#include <doca_log.h>
#include <rte_ring.h>

#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include <aggregator/aggregator_array.h>
#include <analysis/analysis.h>
#include <analysis/observation.h>
#include <block_counter/block_counter.h>
#include <block_metadata.h>
#include <initialize/top_init.h>
#include <kv_pair/kv_pair.h>
#include <mempool/mempool.h>
#include <rnet/rnet.h>
#include <spill_back/spill_back.h>
#include <spill_forward/spill_forward.h>
#include <thread_msg.h>

DOCA_LOG_REGISTER(WORKER_REDUCE_DISTINCT)

#define WORKER_IDLE_US 1000
#define WORKER_BLOCKED_US 1000
#define WORKER_DEFAULT_MAPPER_CALL_RATIO 3
#define WORKER_DEFAULT_READ_AGGR_CALL_RATIO 1

static size_t
worker_block_total_size(const struct block_metadata_t *block_meta)
{
    return sizeof(struct block_metadata_t) + block_meta->size;
}

static int
worker_route_count(const top_ctx_t *ctx)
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
worker_block_is_local(const top_ctx_t *ctx, int rid)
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
worker_peer_ip_for_reducer(const top_ctx_t *ctx, int rid)
{
    if(ctx != NULL && ctx->topology != NULL) {
        return topology_peer_ip_for_reducer(ctx->topology, rid);
    }

    return NULL;
}

static int
worker_validate_block(top_ctx_t *ctx, const struct block_metadata_t *block_meta)
{
    size_t total_size;

    if(ctx == NULL || block_meta == NULL) {
        return -1;
    }

    if(block_meta->mid < 0 || block_meta->mid >= ctx->num_mapper ||
        block_meta->rid < 0 || block_meta->rid >= ctx->num_reducer) {
        DOCA_LOG_ERR("Invalid mapper/reducer id mid=%d rid=%d",
            block_meta->mid, block_meta->rid);
        return -1;
    }

    total_size = worker_block_total_size(block_meta);
    if(total_size > (size_t)ctx->config.block_size) {
        DOCA_LOG_ERR("Invalid block size total=%zu block_size=%zu",
            total_size, (size_t)ctx->config.block_size);
        return -1;
    }

    if(block_meta->size != (size_t)block_meta->num_kv * sizeof(kv_pair_t)) {
        DOCA_LOG_ERR("Inconsistent block size=%zu num_kv=%d",
            block_meta->size, block_meta->num_kv);
        return -1;
    }

    return 0;
}

static int
worker_validate_host_output_block(top_ctx_t *ctx,
    const struct block_metadata_t *block_meta)
{
    size_t total_size;

    if(ctx == NULL || block_meta == NULL) {
        return -1;
    }

    if(block_meta->rid < 0 || block_meta->rid >= ctx->num_reducer) {
        return -1;
    }

    total_size = worker_block_total_size(block_meta);
    if(total_size > (size_t)ctx->config.block_size ||
        block_meta->size != (size_t)block_meta->num_kv * sizeof(kv_pair_t)) {
        return -1;
    }

    return 0;
}

static struct block_metadata_t *
worker_alloc_heap_block(top_ctx_t *ctx)
{
    return (struct block_metadata_t *)malloc((size_t)ctx->config.block_size);
}

static struct dma_task_t *
worker_alloc_dma_task(top_ctx_t *ctx)
{
    struct dma_task_t *task = NULL;

    while(!ctx->force_quit) {
        if(rte_mempool_get(ctx->dma_task_pool, (void **)&task) == 0) {
            return task;
        }
        task = NULL;
        usleep(WORKER_BLOCKED_US);
    }

    return NULL;
}

static struct dma_task_data_t *
worker_alloc_dma_task_data(top_ctx_t *ctx)
{
    struct dma_task_data_t *data = NULL;

    while(!ctx->force_quit) {
        if(rte_mempool_get(ctx->dma_task_data_pool, (void **)&data) == 0) {
            return data;
        }
        data = NULL;
        usleep(WORKER_BLOCKED_US);
    }

    return NULL;
}

static void *
worker_alloc_remote_read(top_ctx_t *ctx)
{
    void *remote_addr = NULL;

    while(remote_addr == NULL && !ctx->force_quit) {
        remote_addr = mempool_remote_alloc(ctx->remote_read_data_mempool);
        if(remote_addr == NULL) {
            usleep(WORKER_BLOCKED_US);
        }
    }

    return remote_addr;
}

static struct block_metadata_t *
worker_alloc_wait_block(top_ctx_t *ctx)
{
    struct block_metadata_t *block_meta = NULL;

    while(block_meta == NULL && !ctx->force_quit) {
        block_meta = (struct block_metadata_t *)mempool_alloc(
            ctx->local_wait_buf_mempool);
        if(block_meta == NULL) {
            usleep(WORKER_BLOCKED_US);
        }
    }

    return block_meta;
}

static int
worker_enqueue_dma_task(top_ctx_t *ctx, struct dma_task_t *task)
{
    while(rte_ring_enqueue(ctx->dma_ring, task) != 0) {
        if(ctx->force_quit) {
            return -1;
        }
        usleep(WORKER_BLOCKED_US);
    }

    return 0;
}

static int
worker_submit_host_block(top_ctx_t *ctx, struct block_metadata_t *block_meta)
{
    struct dma_task_t *task;
    struct dma_task_data_t *data;
    void *remote_addr;
    size_t total_size;

    if(worker_validate_host_output_block(ctx, block_meta) < 0 ||
        block_meta->state != BLOCK_REMOTE_AGGREGATE_DUMP) {
        return -1;
    }

    total_size = worker_block_total_size(block_meta);
    remote_addr = worker_alloc_remote_read(ctx);
    if(remote_addr == NULL) {
        return -1;
    }

    data = worker_alloc_dma_task_data(ctx);
    if(data == NULL) {
        mempool_remote_free(ctx->remote_read_data_mempool, remote_addr);
        return -1;
    }

    task = worker_alloc_dma_task(ctx);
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

    if(worker_enqueue_dma_task(ctx, task) < 0) {
        rte_mempool_put(ctx->dma_task_pool, task);
        rte_mempool_put(ctx->dma_task_data_pool, data);
        mempool_remote_free(ctx->remote_read_data_mempool, remote_addr);
        return -1;
    }

    return 0;
}

static int
worker_enqueue_local_result(top_ctx_t *ctx, struct block_metadata_t *block_meta)
{
    int ring_id;
    int route_count;
    bool log_event = top_trace_enabled(&ctx->trace) ||
        top_analysis_block_logs_enabled(ctx);
    struct block_metadata_t logged_meta;
    if(log_event) logged_meta = *block_meta;

    route_count = worker_route_count(ctx);
    if(route_count <= 0) {
        DOCA_LOG_ERR("No worker route count available for local result block");
        return -1;
    }

    ring_id = block_meta->rid % route_count;
    if(ring_id < 0 || ring_id >= MAX_WORKER_LCORE ||
        ctx->read_aggr_ring[ring_id] == NULL) {
        DOCA_LOG_ERR("Invalid read aggregation ring id %d", ring_id);
        return -1;
    }

    while(rte_ring_enqueue(ctx->read_aggr_ring[ring_id], block_meta) != 0) {
        if(ctx->force_quit) {
            return -1;
        }
        usleep(WORKER_BLOCKED_US);
    }

    if(log_event) top_analysis_log_block_event(ctx, "queued_local", &logged_meta);

    return 0;
}

static int
worker_push_remote_block(top_ctx_t *ctx, struct block_metadata_t *block_meta)
{
    const char *peer_ip;
    size_t total_size;
    int ret;

    peer_ip = worker_peer_ip_for_reducer(ctx, block_meta->rid);
    if(peer_ip == NULL) {
        DOCA_LOG_ERR("Remote result block has no peer_ip mid=%d rid=%d bid=%d",
            block_meta->mid, block_meta->rid, block_meta->bid);
        return -1;
    }

    total_size = worker_block_total_size(block_meta);
    if(total_size > (size_t)ctx->config.block_size) {
        DOCA_LOG_ERR("Block total=%zu exceeds block_size=%" PRIu64,
            total_size, ctx->config.block_size);
        return -1;
    }

    while(!ctx->force_quit) {
        ret = rnet_get_send_pool_occupancy() >= ctx->config.rnet.send_high_watermark
            ? ENOSPC : rnet_push(peer_ip,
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
            if(spill_back_enabled(ctx)) return spill_back_block(ctx, block_meta);
            usleep(WORKER_BLOCKED_US);
            continue;
        }

        DOCA_LOG_ERR("RNET push failed ret=%d mid=%d rid=%d bid=%d",
            ret, block_meta->mid, block_meta->rid, block_meta->bid);
        return -1;
    }

    return -1;
}

static int
worker_route_result_block(top_ctx_t *ctx, struct block_metadata_t *block_meta)
{
    if(worker_validate_block(ctx, block_meta) < 0) {
        return -1;
    }

    block_meta->state = BLOCK_TRANSFERRED;
    top_analysis_log_block_event(ctx, "dpu_produced", block_meta);
    if(worker_block_is_local(ctx, block_meta->rid)) {
        return worker_enqueue_local_result(ctx, block_meta);
    }

    return worker_push_remote_block(ctx, block_meta);
}

static struct block_metadata_t *
worker_alloc_result_block(top_ctx_t *ctx, int mid, int rid)
{
    struct block_metadata_t *block_meta;

    block_meta = worker_alloc_heap_block(ctx);
    if(block_meta == NULL) {
        return NULL;
    }

    block_meta->sid = ctx->sid;
    block_meta->mid = mid;
    block_meta->rid = rid;
    block_meta->size = 0;
    block_meta->num_kv = 0;
    block_meta->state = BLOCK_TRANSFERRED;
    block_meta->bid = block_counter_send_next(&(ctx->write_send_counter[mid][rid]));
    block_meta->flag = 0;

    return block_meta;
}

static size_t
worker_spill_index(const spill_forward_t *spill_forward, int mid, int rid)
{
    return (size_t)mid * (size_t)spill_forward->num_reducer + (size_t)rid;
}

static spill_forward_block_t *
worker_spill_block_create(top_ctx_t *ctx, int mid, int rid)
{
    spill_forward_block_t *block;

    if(ctx == NULL) {
        return NULL;
    }

    block = (spill_forward_block_t *)malloc((size_t)ctx->config.block_size);
    if(block == NULL) {
        return NULL;
    }

    block->meta.sid = ctx->sid;
    block->meta.mid = mid;
    block->meta.rid = rid;
    block->meta.size = 0;
    block->meta.num_kv = 0;
    block->meta.state = BLOCK_TRANSFERRED;
    block->meta.bid = -1;
    block->meta.flag = BLOCK_META_FLAG_BYPASS;

    return block;
}

static void
worker_spill_append_kv(spill_forward_block_t *block,
    const kv_pair_t *src, int count)
{
    kv_pair_t *dst;

    dst = (kv_pair_t *)(block + 1);
    memcpy(dst + block->meta.num_kv, src, (size_t)count * sizeof(kv_pair_t));
    block->meta.num_kv += count;
    block->meta.size = (size_t)block->meta.num_kv * sizeof(kv_pair_t);
}

static int
worker_flush_accumulator_locked(top_ctx_t *ctx, size_t idx)
{
    spill_forward_block_t *block = ctx->spill_forward->blocks[idx];
    if(block == NULL) return 0;
    struct block_metadata_t *meta = &block->meta;
    ctx->spill_forward->blocks[idx] = NULL;
    meta->bid = block_counter_send_next(&ctx->write_send_counter[meta->mid][meta->rid]);
    int ret = worker_route_result_block(ctx, meta);
    if(ret < 0) free(block);
    return ret;
}

static int
worker_forward_uncombined(top_ctx_t *ctx, int mid, int rid, kv_pair_t *pairs,
    int num_kv)
{
    spill_forward_t *forward = ctx->spill_forward;
    size_t idx = worker_spill_index(forward, mid, rid);
    pthread_mutex_t *lock = &forward->locks[idx];
    int consumed = 0;

    pthread_mutex_lock(lock);
    while(consumed < num_kv && !ctx->force_quit) {
        spill_forward_block_t *block = forward->blocks[idx];
        if(block == NULL) {
            block = worker_spill_block_create(ctx, mid, rid);
            if(block == NULL) {
                pthread_mutex_unlock(lock);
                return -1;
            }
            forward->blocks[idx] = block;
        }
        int capacity = (int)ctx->max_kv_per_block - block->meta.num_kv;
        int count = num_kv - consumed;
        if(count > capacity) count = capacity;
        worker_spill_append_kv(block, pairs + consumed, count);
        consumed += count;
        if(block->meta.num_kv == (int)ctx->max_kv_per_block &&
           worker_flush_accumulator_locked(ctx, idx) < 0) {
            pthread_mutex_unlock(lock);
            return -1;
        }
    }
    pthread_mutex_unlock(lock);
    return consumed == num_kv ? 0 : -1;
}

static uint64_t
worker_elapsed_ns(const struct timespec *start, const struct timespec *end)
{
    return (uint64_t)(end->tv_sec - start->tv_sec) * UINT64_C(1000000000) +
        (uint64_t)(end->tv_nsec - start->tv_nsec);
}

static int
worker_send_empty_fin(top_ctx_t *ctx, int mid, int rid)
{
    struct block_metadata_t *block_meta;

    block_meta = worker_alloc_result_block(ctx, mid, rid);
    if(block_meta == NULL) {
        return -1;
    }

    block_meta->flag = BLOCK_META_FLAG_FIN;
    if(worker_route_result_block(ctx, block_meta) < 0) {
        free(block_meta);
        return -1;
    }

    return 0;
}

static int
worker_dump_scope(top_ctx_t *ctx, int mid, int rid)
{
    struct block_metadata_t *block_meta;
    kv_pair_t *kv_arr;
    int max_kv;
    int dumped;

    size_t idx = worker_spill_index(ctx->spill_forward, mid, rid);
    pthread_mutex_lock(&ctx->spill_forward->locks[idx]);
    int flushed = worker_flush_accumulator_locked(ctx, idx);
    pthread_mutex_unlock(&ctx->spill_forward->locks[idx]);
    if(flushed < 0) return -1;

    if((ctx->config.mode == TOP_MODE_FILTER || top_query_mode(ctx->config.mode)) ||
        aggregator_array_is_empty(ctx->write_aggregator, mid, rid)) {
        return worker_send_empty_fin(ctx, mid, rid);
    }

    if(ctx->max_kv_per_block == 0 || ctx->max_kv_per_block > INT_MAX) {
        DOCA_LOG_ERR("Invalid max_kv_per_block=%llu",
            (unsigned long long)ctx->max_kv_per_block);
        return -1;
    }
    max_kv = (int)ctx->max_kv_per_block;

    while(!ctx->force_quit) {
        block_meta = worker_alloc_result_block(ctx, mid, rid);
        if(block_meta == NULL) {
            return -1;
        }

        kv_arr = (kv_pair_t *)(block_meta + 1);
        dumped = aggregator_array_dump(ctx->write_aggregator, mid, rid,
            kv_arr, max_kv);
        block_meta->num_kv = dumped;
        block_meta->size = (size_t)dumped * sizeof(kv_pair_t);
        /* What the mapper combine produced.  Against what it was given, this
         * is the shrink ratio the controller needs. */
        top_observation_record_mapper_output(&ctx->obs, block_meta->size);

        if(aggregator_array_is_empty(ctx->write_aggregator, mid, rid)) {
            block_meta->flag |= BLOCK_META_FLAG_FIN;
        } else if(dumped == 0) {
            free(block_meta);
            DOCA_LOG_ERR("Aggregator dump returned 0 before scope was empty");
            return -1;
        }

        if(worker_route_result_block(ctx, block_meta) < 0) {
            free(block_meta);
            return -1;
        }

        if(aggregator_array_is_empty(ctx->write_aggregator, mid, rid)) {
            return 0;
        }
    }

    return -1;
}

static void
worker_read_reset_counters(top_ctx_t *ctx, int rid)
{
    if(ctx == NULL || rid < 0 || rid >= ctx->num_reducer) {
        return;
    }

    for(int mid = 0; mid < ctx->num_mapper; ++mid) {
        block_counter_recv_reset(&(ctx->read_recv_counter[mid][rid]));
    }
    __atomic_store_n(&(ctx->read_completed_flows[rid]), 0,
        __ATOMIC_RELEASE);
}

static int
worker_read_direct_transfer(top_ctx_t *ctx, int rid,
    kv_pair_t *kv_arr, int num_kv)
{
    struct block_metadata_t *block_meta;

    if(num_kv <= 0) {
        return 0;
    }

    block_meta = worker_alloc_wait_block(ctx);
    if(block_meta == NULL) {
        return -1;
    }

    block_meta->sid = ctx->sid;
    block_meta->mid = -1;
    block_meta->rid = rid;
    block_meta->size = (size_t)num_kv * sizeof(kv_pair_t);
    block_meta->num_kv = num_kv;
    block_meta->state = BLOCK_REMOTE_AGGREGATE_DUMP;
    block_meta->bid = block_counter_send_next(&(ctx->wait_send_counter[rid]));
    block_meta->flag = BLOCK_META_FLAG_BYPASS;

    if(num_kv > 0) {
        memcpy(block_meta + 1, kv_arr, block_meta->size);
    }

    if(worker_submit_host_block(ctx, block_meta) < 0) {
        mempool_free(ctx->local_wait_buf_mempool, block_meta);
        return -1;
    }

    return 0;
}

static int
worker_read_send_empty_fin(top_ctx_t *ctx, int rid)
{
    struct block_metadata_t *block_meta;

    block_meta = worker_alloc_wait_block(ctx);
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

    if(worker_submit_host_block(ctx, block_meta) < 0) {
        mempool_free(ctx->local_wait_buf_mempool, block_meta);
        return -1;
    }

    return 0;
}

static int
worker_read_dump_reducer(top_ctx_t *ctx, int rid)
{
    struct block_metadata_t *block_meta;
    kv_pair_t *kv_arr;
    int max_kv;
    int dumped;
    int final_block;

    if(ctx->max_kv_per_block == 0 || ctx->max_kv_per_block > INT_MAX) {
        DOCA_LOG_ERR("Invalid max_kv_per_block=%llu",
            (unsigned long long)ctx->max_kv_per_block);
        return -1;
    }
    max_kv = (int)ctx->max_kv_per_block;

    if((ctx->config.mode == TOP_MODE_FILTER || top_query_mode(ctx->config.mode)) ||
        aggregator_array_is_empty(ctx->read_aggregator, 0, rid)) {
        if(worker_read_send_empty_fin(ctx, rid) < 0) {
            return -1;
        }
        worker_read_reset_counters(ctx, rid);
        return 0;
    }

    while(!ctx->force_quit) {
        block_meta = worker_alloc_wait_block(ctx);
        if(block_meta == NULL) {
            return -1;
        }

        block_meta->sid = ctx->sid;
        block_meta->mid = -1;
        block_meta->rid = rid;
        block_meta->state = BLOCK_REMOTE_AGGREGATE_DUMP;
        block_meta->bid = block_counter_send_next(&(ctx->wait_send_counter[rid]));
        block_meta->flag = 0;

        kv_arr = (kv_pair_t *)(block_meta + 1);
        dumped = aggregator_array_dump(ctx->read_aggregator, 0, rid,
            kv_arr, max_kv);
        block_meta->num_kv = dumped;
        block_meta->size = (size_t)dumped * sizeof(kv_pair_t);

        final_block = aggregator_array_is_empty(ctx->read_aggregator, 0, rid);
        if(final_block) {
            block_meta->flag |= BLOCK_META_FLAG_FIN;
        } else if(dumped == 0) {
            mempool_free(ctx->local_wait_buf_mempool, block_meta);
            DOCA_LOG_ERR("Read aggregator dump returned 0 before reducer %d was empty",
                rid);
            return -1;
        }

        if(worker_submit_host_block(ctx, block_meta) < 0) {
            mempool_free(ctx->local_wait_buf_mempool, block_meta);
            return -1;
        }

        if(final_block) {
            worker_read_reset_counters(ctx, rid);
            return 0;
        }
    }

    return -1;
}

int
worker_reduce_distinct_process_read_block(top_ctx_t *ctx, int worker_id,
    struct block_metadata_t *block_meta)
{
    kv_pair_t *kv_arr;
    int mid;
    int rid;
    int remaining;
    int flow_done;
    int reducer_done;

    if(worker_validate_block(ctx, block_meta) < 0) {
        if(block_meta != NULL) {
            free(block_meta);
        }
        return -1;
    }

    if(ctx->config.mode != TOP_MODE_REDUCE &&
        ctx->config.mode != TOP_MODE_DISTINCT &&
        ctx->config.mode != TOP_MODE_FILTER && !top_query_mode(ctx->config.mode)) {
        free(block_meta);
        return -1;
    }

    if(ctx->config.mode != TOP_MODE_FILTER && !top_query_mode(ctx->config.mode) && ctx->read_aggregator == NULL) {
        DOCA_LOG_ERR("Read aggregator is not initialized");
        free(block_meta);
        return -1;
    }

    mid = block_meta->mid;
    rid = block_meta->rid;
    flow_done = 0;
    reducer_done = 0;

    /* Every producer routes a reducer block by rid % route_count, so exactly
     * one worker ever touches a given rid.  The per-rid flow counter and the
     * aggregator column below both rely on that.  This used to log and carry
     * on, which would have turned a routing bug into a silent data race
     * instead of a visible failure. */
    if(worker_route_count(ctx) > 0 &&
        (worker_id % worker_route_count(ctx)) != (rid % worker_route_count(ctx))) {
        DOCA_LOG_ERR("Read aggregation task rid %d routed to worker %d; "
            "one rid must be handled by one worker", rid, worker_id);
        free(block_meta);
        ctx->force_quit = 1;
        return -1;
    }

    if(block_meta->flag & BLOCK_META_FLAG_FIN) {
        block_counter_recv_set(&(ctx->read_recv_counter[mid][rid]),
            block_meta->bid);
    }

    kv_arr = (kv_pair_t *)(block_meta + 1);

    if(top_query_mode(ctx->config.mode)) {
        size_t output;
        size_t selected = ctx->config.query.receiver_compute ? (size_t)block_meta->num_kv : 0;
        top_topk_t *witnesses = ctx->query_read_topk ? &ctx->query_read_topk[rid] : NULL;
        if(top_query_prefix_tracked(ctx->config.mode, &ctx->config.query, &ctx->build, witnesses,
            kv_arr, block_meta->num_kv, selected, &output)) { free(block_meta); return -1; }
        remaining = (int)output;
    } else if(ctx->config.mode == TOP_MODE_FILTER) {
        size_t selected = ctx->config.filter_receiver_compute ?
            (size_t)block_meta->num_kv : 0;
        top_filter_result_t result = top_filter_prefix(&ctx->config.filter,
            kv_arr, (size_t)block_meta->num_kv, selected);
        remaining = (int)(result.survivors + result.untouched);
    } else if(block_meta->flag & BLOCK_META_FLAG_BYPASS) {
        remaining = block_meta->num_kv;
    } else {
        remaining = aggregator_array_insert(ctx->read_aggregator, 0, rid,
            kv_arr, block_meta->num_kv, 1.0);
    }

    if(worker_read_direct_transfer(ctx, rid, kv_arr, remaining) < 0) {
        free(block_meta);
        return -1;
    }

    free(block_meta);

    flow_done = block_counter_recv_register(&(ctx->read_recv_counter[mid][rid]));
    if(flow_done) {
        /* Atomic like the bypass worker's: the three worker kinds implement
         * the same protocol step and should not disagree about whether it
         * needs synchronisation. */
        reducer_done = __atomic_add_fetch(&(ctx->read_completed_flows[rid]), 1,
            __ATOMIC_ACQ_REL) == ctx->num_mapper;
        if(reducer_done) {
            DOCA_LOG_INFO("Worker %d: all mapper streams received for rid=%d",
                worker_id, rid);
        }
    }

    if(reducer_done) {
        DOCA_LOG_INFO("Worker %d: reducer input complete for rid=%d, dumping reducer",
            worker_id, rid);
        return worker_read_dump_reducer(ctx, rid);
    }

    return 0;
}

static int
worker_process_prefix(top_ctx_t *ctx, int worker_id, int mid, int rid, kv_pair_t *pairs,
    int count, double alpha, aggregator_observation_t *observation)
{
    if(top_query_mode(ctx->config.mode)) {
        size_t output;
        top_topk_t *witnesses = ctx->query_write_topk[worker_id] ? &ctx->query_write_topk[worker_id][rid] : NULL;
        if(top_query_prefix_tracked(ctx->config.mode, &ctx->config.query, &ctx->build, witnesses,
            pairs, count, (size_t)(alpha * count), &output)) return -1;
        if(observation) observation->eliminated = count - output;
        return (int)output;
    }
    if(ctx->config.mode == TOP_MODE_FILTER) {
        size_t selected = (size_t)(alpha * (double)count);
        top_filter_result_t result = top_filter_prefix(&ctx->config.filter,
            pairs, (size_t)count, selected);
        if(observation != NULL) observation->eliminated = result.eliminated;
        return (int)(result.survivors + result.untouched);
    }
    return aggregator_array_insert_observed(ctx->write_aggregator, mid, rid,
        pairs, count, alpha, observation);
}

int
worker_reduce_distinct_process_block(top_ctx_t *ctx, int worker_id,
    struct block_metadata_t *block_meta)
{
    kv_pair_t *kv_arr;
    int mid;
    int rid;
    int leftover;
    int input_count;
    int selected_count;
    int bypass_count;
    double alpha;
    struct timespec compute_start;
    struct timespec compute_end;
    uint64_t compute_ns = 0;

    if(worker_id < 0 || worker_id >= MAX_WORKER_LCORE || worker_validate_block(ctx, block_meta) < 0) {
        if(ctx != NULL && ctx->local_write_buf_mempool != NULL &&
            block_meta != NULL) {
            mempool_free(ctx->local_write_buf_mempool, block_meta);
        }
        return -1;
    }

    if(ctx->config.mode != TOP_MODE_REDUCE &&
        ctx->config.mode != TOP_MODE_DISTINCT &&
        ctx->config.mode != TOP_MODE_FILTER && !top_query_mode(ctx->config.mode)) {
        DOCA_LOG_ERR("reduce/distinct/filter worker used in mode %d",
            ctx->config.mode);
        mempool_free(ctx->local_write_buf_mempool, block_meta);
        return -1;
    }

    if((ctx->config.mode != TOP_MODE_FILTER && !top_query_mode(ctx->config.mode) && ctx->write_aggregator == NULL) ||
        ctx->spill_forward == NULL) {
        DOCA_LOG_ERR("Worker structures are not initialized");
        mempool_free(ctx->local_write_buf_mempool, block_meta);
        return -1;
    }

    mid = block_meta->mid;
    rid = block_meta->rid;

    if(block_meta->flag & BLOCK_META_FLAG_FIN) {
        block_counter_recv_set(&(ctx->write_recv_counter[mid][rid]),
            block_meta->bid);
    }

    kv_arr = (kv_pair_t *)(block_meta + 1);
    input_count = block_meta->num_kv;
    alpha = alpha_controller_get(&ctx->alpha_controller);
    selected_count = (int)(alpha * (double)input_count);
    if(selected_count < 0) selected_count = 0;
    if(selected_count > input_count) selected_count = input_count;
    bypass_count = input_count - selected_count;

    aggregator_observation_t observation = {0};
    bool measure_compute = ctx->obs.enabled && selected_count > 0;
    if(measure_compute) clock_gettime(CLOCK_MONOTONIC, &compute_start);
    leftover = worker_process_prefix(ctx, worker_id, mid, rid,
        kv_arr, input_count, alpha, ctx->obs.enabled ? &observation : NULL);
    if(leftover < 0) { mempool_free(ctx->local_write_buf_mempool, block_meta); return -1; }
    if(measure_compute) {
        clock_gettime(CLOCK_MONOTONIC, &compute_end);
        compute_ns = worker_elapsed_ns(&compute_start, &compute_end);
    }
    int returned = leftover - bypass_count;
    top_observation_record_mapper_output(&ctx->obs,
        (uint64_t)returned * sizeof(kv_pair_t));
    bool remote = !worker_block_is_local(ctx, rid);
    int second_count = 0;
    if(ctx->config.alpha.mode == TOP_ALPHA_PASSIVE && remote && bypass_count > 0 &&
       rnet_get_send_pool_occupancy() >= ctx->config.rnet.send_high_watermark) {
        aggregator_observation_t second = {0};
        second_count = bypass_count;
        /* The first call packs R before untouched B. Only B is new work;
         * refeeding R would count rejected/evicted records in the CMS again. */
        if(ctx->obs.enabled) clock_gettime(CLOCK_MONOTONIC, &compute_start);
        int remaining = worker_process_prefix(ctx, worker_id, mid, rid, kv_arr + returned,
            bypass_count, 1.0, ctx->obs.enabled ? &second : NULL);
        if(remaining < 0) { mempool_free(ctx->local_write_buf_mempool, block_meta); return -1; }
        if(ctx->obs.enabled) {
            clock_gettime(CLOCK_MONOTONIC, &compute_end);
            compute_ns += worker_elapsed_ns(&compute_start, &compute_end);
        }
        observation.eliminated += second.eliminated;
        top_observation_record_mapper_output(&ctx->obs,
            (uint64_t)remaining * sizeof(kv_pair_t));
        leftover = returned + remaining;
    }
    top_observation_record_mapper(&ctx->obs,
        (uint64_t)input_count * sizeof(kv_pair_t),
        (uint64_t)selected_count * sizeof(kv_pair_t),
        (uint64_t)second_count * sizeof(kv_pair_t),
        (uint64_t)observation.eliminated * sizeof(kv_pair_t), compute_ns, remote);
    if(worker_forward_uncombined(ctx, mid, rid, kv_arr, leftover) < 0) {
        mempool_free(ctx->local_write_buf_mempool, block_meta);
        return -1;
    }
    if(ctx->config.watchdog.stall_timeout_ms)
        atomic_fetch_add_explicit(&ctx->watchdog_progress, 1, memory_order_relaxed);

    mempool_free(ctx->local_write_buf_mempool, block_meta);

    if(block_counter_recv_register(&(ctx->write_recv_counter[mid][rid]))) {
        DOCA_LOG_INFO("Worker %d: write stream complete mid=%d rid=%d, dumping scope",
            worker_id, mid, rid);
        return worker_dump_scope(ctx, mid, rid);
    }

    return 0;
}

static int
worker_reduce_distinct_mapper_loop(top_ctx_t *ctx, int worker_id)
{
    struct block_metadata_t *block_meta;

    block_meta = NULL;
    if(rte_ring_dequeue(ctx->work_ring, (void **)&block_meta) != 0) {
        return -1;
    }

    if(worker_reduce_distinct_process_block(ctx, worker_id, block_meta) < 0) {
        DOCA_LOG_ERR("Failed to process mapper block in worker %d",
            worker_id);
        ctx->force_quit = 1;
        return -1;
    }

    return 0;
}

static int
worker_reduce_distinct_read_loop(top_ctx_t *ctx, int worker_id)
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

    if(worker_reduce_distinct_process_read_block(ctx, worker_id,
        block_meta) < 0) {
        DOCA_LOG_ERR("Failed to process read block in worker %d",
            worker_id);
        return -1;
    }

    return 0;
}

static int
worker_normalize_ratio(int ratio, int fallback)
{
    return (ratio > 0) ? ratio : fallback;
}

int
worker_reduce_distinct_run_with_ratio(top_ctx_t *ctx, int worker_id,
    int mapper_call_ratio,
    int read_aggr_call_ratio)
{
    int mapper_calls;
    int read_calls;
    int did_work;

    if(ctx == NULL || ctx->work_ring == NULL ||
        worker_id < 0 || worker_id >= MAX_WORKER_LCORE) {
        return -1;
    }

    mapper_calls = worker_normalize_ratio(mapper_call_ratio,
        WORKER_DEFAULT_MAPPER_CALL_RATIO);
    read_calls = worker_normalize_ratio(read_aggr_call_ratio,
        WORKER_DEFAULT_READ_AGGR_CALL_RATIO);

    sem_wait(&(ctx->worker_all_started));
    sem_post(&(ctx->worker_all_started));

    DOCA_LOG_INFO("Reduce/distinct/filter worker %d started with mapper:read ratio %d:%d",
        worker_id, mapper_calls, read_calls);

    while(!ctx->force_quit) {
        did_work = 0;

        for(int i = 0; i < mapper_calls && !ctx->force_quit; ++i) {
            if(worker_reduce_distinct_mapper_loop(ctx, worker_id) == 0) {
                did_work = 1;
            }
        }

        for(int i = 0; i < read_calls && !ctx->force_quit; ++i) {
            if(worker_reduce_distinct_read_loop(ctx, worker_id) == 0) {
                did_work = 1;
            }
        }

        if(!did_work) {
            /* Nothing to process.  Record it: a compute rate must be divided
             * by the time the stage was working, not by wall time, or an
             * under-fed DPU reads as a slow one -- and a controller that
             * believes that gives it even less to do. */
            usleep(WORKER_IDLE_US);
            top_observation_record_worker_idle(&ctx->obs,
                (uint64_t)WORKER_IDLE_US * 1000ULL);
        }
    }

    return 0;
}

int
worker_reduce_distinct_run(top_ctx_t *ctx, int worker_id)
{
    int mapper_call_ratio;
    int read_call_ratio;

    if(ctx == NULL) {
        return -1;
    }

    mapper_call_ratio = worker_normalize_ratio(
        ctx->config.worker_mapper_call_ratio,
        WORKER_DEFAULT_MAPPER_CALL_RATIO);
    read_call_ratio = worker_normalize_ratio(
        ctx->config.worker_read_aggr_call_ratio,
        WORKER_DEFAULT_READ_AGGR_CALL_RATIO);

    return worker_reduce_distinct_run_with_ratio(ctx, worker_id,
        mapper_call_ratio, read_call_ratio);
}

int
worker_reduce_distinct_run_arg(void *arg)
{
    struct worker_reduce_distinct_args *worker_args;

    if(arg == NULL) {
        return -1;
    }

    worker_args = (struct worker_reduce_distinct_args *)arg;
    return worker_reduce_distinct_run_with_ratio(worker_args->ctx,
        worker_args->worker_id,
        worker_args->mapper_call_ratio, worker_args->read_aggr_call_ratio);
}
