#include <scheduler/top_scheduler.h>

#include <initialize/top_init.h>
#include <spill_back/spill_back.h>
#include <analysis/analysis.h>
#include <analysis/observation.h>
#include <thread_msg.h>

#include <doca_error.h>
#include <doca_log.h>
#include <rte_cycles.h>
#include <rte_lcore.h>
#include <rte_mempool.h>
#include <rte_ring.h>

#include <stdint.h>
#include <stdlib.h>
#include <string.h>

DOCA_LOG_REGISTER(TOP_SCHEDULER)

#define TOP_SCHED_WAIT_MAX_NUM \
    ((CC_MAX_MSG_SIZE - sizeof(struct msg_wait_batch_t)) / sizeof(struct msg_wait_t))
#define TOP_SCHED_QUEUE_INIT_CAP 256

struct top_wait_entry {
    void *addr;
    size_t size;
};

struct top_write_queue {
    struct write_task_t *items;
    size_t cap;
    size_t head;
    size_t len;
};

struct top_ptr_queue {
    void **items;
    size_t cap;
    size_t head;
    size_t len;
};

struct top_wait_queue {
    struct top_wait_entry *items;
    size_t cap;
    size_t head;
    size_t len;
};

struct top_block_queue {
    struct block_metadata_t **items;
    size_t cap;
    size_t head;
    size_t len;
};

struct top_scheduler_state {
    top_ctx_t *ctx;
    uint8_t cc_send_buf[CC_MAX_MSG_SIZE];
    bool cc_send_busy;
    bool control_plane_failed;
    struct top_write_queue pending_writes;
    struct top_ptr_queue pending_free;
    struct top_wait_queue pending_wait;
    struct top_block_queue pending_work;
};

static size_t
top_scheduler_block_total_size(const struct block_metadata_t *block_meta)
{
    return sizeof(struct block_metadata_t) + block_meta->size;
}

static int
top_write_queue_grow(struct top_write_queue *queue)
{
    struct write_task_t *new_items;
    size_t new_cap;

    new_cap = (queue->cap == 0) ? TOP_SCHED_QUEUE_INIT_CAP : queue->cap * 2;
    new_items = calloc(new_cap, sizeof(*new_items));
    if(new_items == NULL) {
        return -1;
    }

    for(size_t i = 0; i < queue->len; ++i) {
        new_items[i] = queue->items[(queue->head + i) % queue->cap];
    }

    free(queue->items);
    queue->items = new_items;
    queue->cap = new_cap;
    queue->head = 0;
    return 0;
}

static int
top_ptr_queue_grow(struct top_ptr_queue *queue)
{
    void **new_items;
    size_t new_cap;

    new_cap = (queue->cap == 0) ? TOP_SCHED_QUEUE_INIT_CAP : queue->cap * 2;
    new_items = calloc(new_cap, sizeof(*new_items));
    if(new_items == NULL) {
        return -1;
    }

    for(size_t i = 0; i < queue->len; ++i) {
        new_items[i] = queue->items[(queue->head + i) % queue->cap];
    }

    free(queue->items);
    queue->items = new_items;
    queue->cap = new_cap;
    queue->head = 0;
    return 0;
}

static int
top_wait_queue_grow(struct top_wait_queue *queue)
{
    struct top_wait_entry *new_items;
    size_t new_cap;

    new_cap = (queue->cap == 0) ? TOP_SCHED_QUEUE_INIT_CAP : queue->cap * 2;
    new_items = calloc(new_cap, sizeof(*new_items));
    if(new_items == NULL) {
        return -1;
    }

    for(size_t i = 0; i < queue->len; ++i) {
        new_items[i] = queue->items[(queue->head + i) % queue->cap];
    }

    free(queue->items);
    queue->items = new_items;
    queue->cap = new_cap;
    queue->head = 0;
    return 0;
}

static int
top_block_queue_grow(struct top_block_queue *queue)
{
    struct block_metadata_t **new_items;
    size_t new_cap;

    new_cap = (queue->cap == 0) ? TOP_SCHED_QUEUE_INIT_CAP : queue->cap * 2;
    new_items = calloc(new_cap, sizeof(*new_items));
    if(new_items == NULL) {
        return -1;
    }

    for(size_t i = 0; i < queue->len; ++i) {
        new_items[i] = queue->items[(queue->head + i) % queue->cap];
    }

    free(queue->items);
    queue->items = new_items;
    queue->cap = new_cap;
    queue->head = 0;
    return 0;
}

static int
top_write_queue_push(struct top_write_queue *queue,
    const struct write_task_t *item)
{
    size_t tail;

    if(queue == NULL || item == NULL) {
        return -1;
    }

    if(queue->len == queue->cap) {
        if(top_write_queue_grow(queue) < 0) {
            return -1;
        }
    }

    tail = (queue->head + queue->len) % queue->cap;
    queue->items[tail] = *item;
    ++queue->len;
    return 0;
}

static struct write_task_t *
top_write_queue_front(struct top_write_queue *queue)
{
    if(queue == NULL || queue->len == 0) {
        return NULL;
    }

    return &(queue->items[queue->head]);
}

static void
top_write_queue_pop(struct top_write_queue *queue)
{
    if(queue == NULL || queue->len == 0) {
        return;
    }

    queue->head = (queue->head + 1) % queue->cap;
    --queue->len;
}

static int
top_ptr_queue_push(struct top_ptr_queue *queue, void *item)
{
    size_t tail;

    if(queue == NULL) {
        return -1;
    }

    if(queue->len == queue->cap) {
        if(top_ptr_queue_grow(queue) < 0) {
            return -1;
        }
    }

    tail = (queue->head + queue->len) % queue->cap;
    queue->items[tail] = item;
    ++queue->len;
    return 0;
}

static void *
top_ptr_queue_at(const struct top_ptr_queue *queue, size_t idx)
{
    if(queue == NULL || idx >= queue->len) {
        return NULL;
    }

    return queue->items[(queue->head + idx) % queue->cap];
}

static void
top_ptr_queue_pop_n(struct top_ptr_queue *queue, size_t count)
{
    if(queue == NULL || count == 0) {
        return;
    }
    if(count > queue->len) {
        count = queue->len;
    }

    queue->head = (queue->head + count) % queue->cap;
    queue->len -= count;
}

static int
top_wait_queue_push(struct top_wait_queue *queue,
    const struct top_wait_entry *item)
{
    size_t tail;

    if(queue == NULL || item == NULL) {
        return -1;
    }

    if(queue->len == queue->cap) {
        if(top_wait_queue_grow(queue) < 0) {
            return -1;
        }
    }

    tail = (queue->head + queue->len) % queue->cap;
    queue->items[tail] = *item;
    ++queue->len;
    return 0;
}

static struct top_wait_entry *
top_wait_queue_at(struct top_wait_queue *queue, size_t idx)
{
    if(queue == NULL || idx >= queue->len) {
        return NULL;
    }

    return &(queue->items[(queue->head + idx) % queue->cap]);
}

static void
top_wait_queue_pop_n(struct top_wait_queue *queue, size_t count)
{
    if(queue == NULL || count == 0) {
        return;
    }
    if(count > queue->len) {
        count = queue->len;
    }

    queue->head = (queue->head + count) % queue->cap;
    queue->len -= count;
}

static int
top_block_queue_push(struct top_block_queue *queue,
    struct block_metadata_t *item)
{
    size_t tail;

    if(queue == NULL || item == NULL) {
        return -1;
    }

    if(queue->len == queue->cap) {
        if(top_block_queue_grow(queue) < 0) {
            return -1;
        }
    }

    tail = (queue->head + queue->len) % queue->cap;
    queue->items[tail] = item;
    ++queue->len;
    return 0;
}

static struct block_metadata_t *
top_block_queue_front(struct top_block_queue *queue)
{
    if(queue == NULL || queue->len == 0) {
        return NULL;
    }

    return queue->items[queue->head];
}

static void
top_block_queue_pop(struct top_block_queue *queue)
{
    if(queue == NULL || queue->len == 0) {
        return;
    }

    queue->head = (queue->head + 1) % queue->cap;
    --queue->len;
}

static void
top_scheduler_destroy_state(struct top_scheduler_state *sched)
{
    if(sched == NULL) {
        return;
    }

    free(sched->pending_writes.items);
    free(sched->pending_free.items);
    free(sched->pending_wait.items);
    free(sched->pending_work.items);
    memset(&(sched->pending_writes), 0, sizeof(sched->pending_writes));
    memset(&(sched->pending_free), 0, sizeof(sched->pending_free));
    memset(&(sched->pending_wait), 0, sizeof(sched->pending_wait));
    memset(&(sched->pending_work), 0, sizeof(sched->pending_work));
}

static void
top_scheduler_progress_cc(struct top_scheduler_state *sched)
{
    if(sched == NULL || !sched->cc_send_busy) {
        return;
    }

    if(__atomic_load_n(&(sched->ctx->cc_state.inflight_sends), __ATOMIC_SEQ_CST) == 0) {
        sched->cc_send_busy = false;
    }
}

static void
top_scheduler_fail_control_plane(struct top_scheduler_state *sched,
    const char *op, doca_error_t result)
{
    if(sched == NULL || sched->ctx == NULL) {
        return;
    }

    if(!sched->control_plane_failed) {
        if(result == DOCA_ERROR_CONNECTION_ABORTED) {
            DOCA_LOG_INFO("Host control connection closed during %s; stopping scheduler",
                (op != NULL) ? op : "unknown operation");
        } else {
            DOCA_LOG_ERR("Host control plane %s failed: %s; stopping scheduler",
                (op != NULL) ? op : "operation",
                doca_error_get_descr(result));
        }
        sched->control_plane_failed = true;
    }
    sched->ctx->force_quit = 1;
}

static doca_error_t
top_scheduler_send_copy(struct top_scheduler_state *sched, const void *buf, size_t len)
{
    doca_error_t result;

    if(sched == NULL || buf == NULL || len == 0 || len > CC_MAX_MSG_SIZE) {
        return DOCA_ERROR_INVALID_VALUE;
    }

    top_scheduler_progress_cc(sched);
    if(sched->ctx->cc_state.conn_error != DOCA_SUCCESS) {
        return sched->ctx->cc_state.conn_error;
    }
    if(sched->cc_send_busy) {
        return DOCA_ERROR_AGAIN;
    }

    memcpy(sched->cc_send_buf, buf, len);
    result = cc_send_msg(&(sched->ctx->cc_state), sched->cc_send_buf, len,
        &(sched->ctx->cc_peer), (union doca_data){.u64 = 0});
    if(result == DOCA_SUCCESS) {
        sched->cc_send_busy = true;
    }

    return result;
}

static int
top_scheduler_queue_free(struct top_scheduler_state *sched, void *remote_addr)
{
    if(sched == NULL || remote_addr == NULL) {
        return -1;
    }

    if(top_ptr_queue_push(&(sched->pending_free), remote_addr) < 0) {
        DOCA_LOG_ERR("Failed to queue host free notification");
        sched->ctx->force_quit = 1;
        return -1;
    }

    return 0;
}

static int
top_scheduler_queue_wait(struct top_scheduler_state *sched,
    void *remote_addr, size_t size)
{
    struct top_wait_entry entry;

    if(sched == NULL || remote_addr == NULL) {
        return -1;
    }

    entry.addr = remote_addr;
    entry.size = size;
    if(top_wait_queue_push(&(sched->pending_wait), &entry) < 0) {
        DOCA_LOG_ERR("Failed to queue host wait notification");
        sched->ctx->force_quit = 1;
        return -1;
    }

    return 0;
}

static struct dma_task_t *
top_scheduler_alloc_dma_task(top_ctx_t *ctx)
{
    struct dma_task_t *task = NULL;
    rte_mempool_get(ctx->dma_task_pool, (void **)&task);
    return task;
}

static struct dma_task_data_t *
top_scheduler_alloc_dma_task_data(top_ctx_t *ctx)
{
    struct dma_task_data_t *data = NULL;
    rte_mempool_get(ctx->dma_task_data_pool, (void **)&data);
    return data;
}

static int
top_scheduler_enqueue_dma_task(top_ctx_t *ctx, struct dma_task_t *task)
{
    return (rte_ring_enqueue(ctx->dma_ring, task) == 0) ? 0 : -1;
}

static int
top_scheduler_handle_write_msg(struct top_scheduler_state *sched,
    const struct msg_write_t *msg_write, size_t msg_len)
{
    const struct write_task_t *write_tasks;
    size_t required_len;

    if(sched == NULL || msg_write == NULL || msg_write->num_task < 0) {
        return -1;
    }

    required_len = sizeof(*msg_write) +
        (size_t)msg_write->num_task * sizeof(struct write_task_t);
    if(msg_len < required_len) {
        DOCA_LOG_WARN("MSG_WRITE too short: len=%zu required=%zu", msg_len, required_len);
        return -1;
    }

    write_tasks = (const struct write_task_t *)(msg_write + 1);
    for(int i = 0; i < msg_write->num_task; ++i) {
        if(top_write_queue_push(&(sched->pending_writes), &(write_tasks[i])) < 0) {
            DOCA_LOG_ERR("Failed to queue MSG_WRITE task %d", i);
            sched->ctx->force_quit = 1;
            return -1;
        }
    }

    return 0;
}

static int
top_scheduler_handle_host_msg(struct top_scheduler_state *sched, void *msg, size_t msg_len)
{
    top_ctx_t *ctx = sched->ctx;
    int type;
    struct msg_free_t *msg_free;
    void **msg_free_addrs;

    if(msg == NULL || msg_len < sizeof(int)) {
        return -1;
    }

    type = *((int *)msg);
    switch(type) {
    case MSG_TYPE_WRITE:
        return top_scheduler_handle_write_msg(sched, (const struct msg_write_t *)msg, msg_len);
    case MSG_TYPE_FREE:
        if(msg_len < sizeof(struct msg_free_t)) {
            return -1;
        }
        msg_free = (struct msg_free_t *)msg;
        if(msg_len < sizeof(*msg_free) + (size_t)msg_free->addr_num * sizeof(void *)) {
            return -1;
        }
        msg_free_addrs = (void **)(msg_free + 1);
        for(int i = 0; i < msg_free->addr_num; ++i) {
            mempool_remote_free(ctx->remote_read_data_mempool, msg_free_addrs[i]);
        }
        return 0;
    default:
        DOCA_LOG_WARN("Scheduler received unsupported host message type %d", type);
        return -1;
    }
}

static int
top_scheduler_poll_host(struct top_scheduler_state *sched)
{
    char msg[CC_MAX_MSG_SIZE];
    size_t msg_len;
    doca_error_t result;
    int processed = 0;

    for(int i = 0; i < LOOP_CNT_MSG; ++i) {
        msg_len = sizeof(msg);
        result = cc_recv_msg(&(sched->ctx->cc_state), msg,
            &msg_len, &(sched->ctx->cc_peer));
        if(result == DOCA_ERROR_AGAIN) {
            break;
        }
        if(result != DOCA_SUCCESS) {
            top_scheduler_fail_control_plane(sched, "receive", result);
            return -1;
        }

        if(top_scheduler_handle_host_msg(sched, msg, msg_len) < 0) {
            DOCA_LOG_ERR("Failed to handle host control message");
            sched->ctx->force_quit = 1;
            return -1;
        }
        ++processed;
    }

    return processed;
}

static int
top_scheduler_process_pending_work(struct top_scheduler_state *sched)
{
    struct block_metadata_t *block_meta;
    int moved = 0;

    while((block_meta = top_block_queue_front(&(sched->pending_work))) != NULL) {
        if(rte_ring_enqueue(sched->ctx->work_ring, block_meta) != 0) {
            break;
        }
        top_block_queue_pop(&(sched->pending_work));
        ++moved;
    }

    return moved;
}

static int
top_scheduler_process_pending_writes(struct top_scheduler_state *sched)
{
    top_ctx_t *ctx = sched->ctx;
    struct write_task_t *write_task;
    struct dma_task_t *task;
    struct dma_task_data_t *data;
    void *dst_addr;
    int prepared = 0;

    for(int i = 0; i < LOOP_CNT_DMA_SUBMIT; ++i) {
        write_task = top_write_queue_front(&(sched->pending_writes));
        if(write_task == NULL) {
            break;
        }

        if(write_task->size < sizeof(struct block_metadata_t) ||
            write_task->size > (size_t)ctx->config.block_size) {
            DOCA_LOG_WARN("Dropping invalid pending write size %zu and returning host slot",
                write_task->size);
            (void)top_scheduler_queue_free(sched, write_task->addr);
            top_write_queue_pop(&(sched->pending_writes));
            continue;
        }

        dst_addr = mempool_alloc(ctx->local_write_buf_mempool);
        if(dst_addr == NULL) {
            break;
        }

        data = top_scheduler_alloc_dma_task_data(ctx);
        if(data == NULL) {
            mempool_free(ctx->local_write_buf_mempool, dst_addr);
            break;
        }

        task = top_scheduler_alloc_dma_task(ctx);
        if(task == NULL) {
            rte_mempool_put(ctx->dma_task_data_pool, data);
            mempool_free(ctx->local_write_buf_mempool, dst_addr);
            break;
        }

        memset(data, 0, sizeof(*data));
        data->addr = dst_addr;
        data->remote_addr = write_task->addr;
        data->meta.state = BLOCK_PARTITIONED;

        memset(task, 0, sizeof(*task));
        task->direction = DMA_TASK_HOST_TO_DPU;
        task->src_addr = write_task->addr;
        task->dst_addr = dst_addr;
        task->size = write_task->size;
        task->src_mmap = ctx->write_data_mmap;
        task->dst_mmap = ctx->local_write_buf_mmap;
        task->data = data;

        if(top_scheduler_enqueue_dma_task(ctx, task) < 0) {
            rte_mempool_put(ctx->dma_task_pool, task);
            rte_mempool_put(ctx->dma_task_data_pool, data);
            mempool_free(ctx->local_write_buf_mempool, dst_addr);
            break;
        }

        top_write_queue_pop(&(sched->pending_writes));
        ++prepared;
    }

    return prepared;
}

static int
top_scheduler_flush_free(struct top_scheduler_state *sched, bool force)
{
    top_ctx_t *ctx = sched->ctx;
    size_t batch_num;
    size_t msg_size;
    doca_error_t result;

    if(ctx->host_msg_free == NULL || sched->pending_free.len == 0) {
        return 0;
    }
    if(!force && sched->pending_free.len < HOST_FREE_FLUSH_NUM) {
        return 0;
    }

    batch_num = sched->pending_free.len;
    if(batch_num > HOST_FREE_MAX_NUM) {
        batch_num = HOST_FREE_MAX_NUM;
    }

    ctx->host_msg_free->type = MSG_TYPE_FREE;
    ctx->host_msg_free->addr_num = (int)batch_num;
    for(size_t i = 0; i < batch_num; ++i) {
        ctx->host_msg_free_addrs[i] = top_ptr_queue_at(&(sched->pending_free), i);
    }

    msg_size = sizeof(struct msg_free_t) + batch_num * sizeof(void *);
    result = top_scheduler_send_copy(sched, ctx->host_msg_free_buf, msg_size);
    if(result != DOCA_SUCCESS) {
        if(result != DOCA_ERROR_AGAIN) {
            top_scheduler_fail_control_plane(sched, "MSG_FREE send", result);
        }
        return -1;
    }

    top_ptr_queue_pop_n(&(sched->pending_free), batch_num);
    return 0;
}

static int
top_scheduler_flush_wait(struct top_scheduler_state *sched, bool force)
{
    top_ctx_t *ctx = sched->ctx;
    size_t batch_num;
    size_t msg_size;
    doca_error_t result;

    if(ctx->host_msg_wait_batch == NULL || sched->pending_wait.len == 0) {
        return 0;
    }
    if(!force && sched->pending_wait.len < HOST_WAIT_FLUSH_NUM) {
        return 0;
    }

    batch_num = sched->pending_wait.len;
    if(batch_num > TOP_SCHED_WAIT_MAX_NUM) {
        batch_num = TOP_SCHED_WAIT_MAX_NUM;
    }

    ctx->host_msg_wait_batch->type = MSG_TYPE_WAIT_BATCH;
    ctx->host_msg_wait_batch->num_task = (int)batch_num;
    for(size_t i = 0; i < batch_num; ++i) {
        struct top_wait_entry *entry = top_wait_queue_at(&(sched->pending_wait), i);
        ctx->host_msg_waits[i].type = MSG_TYPE_WAIT;
        ctx->host_msg_waits[i].addr = entry->addr;
        ctx->host_msg_waits[i].size = entry->size;
    }

    msg_size = sizeof(struct msg_wait_batch_t) +
        batch_num * sizeof(struct msg_wait_t);
    result = top_scheduler_send_copy(sched, ctx->host_msg_wait_batch_buf, msg_size);
    if(result != DOCA_SUCCESS) {
        if(result != DOCA_ERROR_AGAIN) {
            top_scheduler_fail_control_plane(sched, "MSG_WAIT send", result);
        }
        return -1;
    }

    top_wait_queue_pop_n(&(sched->pending_wait), batch_num);
    return 0;
}

/* A block that is now safely queued for a worker has arrived.  Both the
 * analysis log and the input-rate observation key off exactly this moment:
 * counting a block that was subsequently dropped would inflate the offered
 * rate the controller sees. */
static void
top_scheduler_note_host_arrival(top_ctx_t *ctx, const void *addr)
{
    const struct block_metadata_t *block_meta = addr;

    top_analysis_log_block_event(ctx, "host_to_dpu_arrive", block_meta);
    top_observation_record_host_to_dpu(&ctx->obs,
        block_meta->size);
    if(ctx->config.watchdog.stall_timeout_ms)
        atomic_fetch_add_explicit(&ctx->watchdog_progress, 1, memory_order_relaxed);
}

static int
top_scheduler_handle_dma_completion(struct top_scheduler_state *sched,
    doca_error_t dma_result, struct dma_task_data_t *data)
{
    top_ctx_t *ctx = sched->ctx;
    size_t total_size;

    if(data == NULL) {
        return -1;
    }

    if(spill_back_dma_completion_is_spill(data)) {
        return spill_back_handle_dma_completion(ctx, dma_result, data,
            top_mapper_rnet_push_cb, NULL);
    }

    if(dma_result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("DMA completed with error for state %d: %s",
            data->meta.state, doca_error_get_descr(dma_result));
        if(data->meta.state == BLOCK_PARTITIONED && data->addr != NULL) {
            mempool_free(ctx->local_write_buf_mempool, data->addr);
            if(data->remote_addr != NULL) {
                (void)top_scheduler_queue_free(sched, data->remote_addr);
            }
        } else if(data->meta.state == BLOCK_LOCAL_AGGREGATE_DUMP &&
                  data->addr != NULL) {
            mempool_free(ctx->local_write_buf_mempool, data->addr);
            if(data->remote_addr != NULL) {
                mempool_remote_free(ctx->remote_read_data_mempool, data->remote_addr);
            }
        } else if(data->meta.state == BLOCK_REMOTE_AGGREGATE_DUMP &&
                  data->addr != NULL) {
            mempool_free(ctx->local_wait_buf_mempool, data->addr);
            if(data->remote_addr != NULL) {
                mempool_remote_free(ctx->remote_read_data_mempool, data->remote_addr);
            }
        }
        rte_mempool_put(ctx->dma_task_data_pool, data);
        return -1;
    }

    switch(data->meta.state) {
    case BLOCK_PARTITIONED:
        (void)top_scheduler_queue_free(sched, data->remote_addr);
        if(rte_ring_enqueue(ctx->work_ring, data->addr) != 0) {
            if(top_block_queue_push(&(sched->pending_work),
                (struct block_metadata_t *)data->addr) < 0) {
                DOCA_LOG_ERR("Failed to queue completed HOST->DPU block for workers");
                mempool_free(ctx->local_write_buf_mempool, data->addr);
                ctx->force_quit = 1;
            } else {
                top_scheduler_note_host_arrival(ctx, data->addr);
            }
        } else {
            top_scheduler_note_host_arrival(ctx, data->addr);
        }
        break;
    case BLOCK_LOCAL_AGGREGATE_DUMP:
        total_size = top_scheduler_block_total_size(&(data->meta));
        top_analysis_log_block_event(ctx, "dpu_to_host_arrive", &(data->meta));
        mempool_free(ctx->local_write_buf_mempool, data->addr);
        (void)top_scheduler_queue_wait(sched, data->remote_addr, total_size);
        break;
    case BLOCK_REMOTE_AGGREGATE_DUMP:
        total_size = top_scheduler_block_total_size(&(data->meta));
        top_analysis_log_block_event(ctx, "dpu_to_host_arrive", &(data->meta));
        mempool_free(ctx->local_wait_buf_mempool, data->addr);
        (void)top_scheduler_queue_wait(sched, data->remote_addr, total_size);
        break;
    default:
        DOCA_LOG_WARN("DMA completion has unsupported block state %d", data->meta.state);
        break;
    }

    rte_mempool_put(ctx->dma_task_data_pool, data);
    return 0;
}

static int
top_scheduler_poll_dma_completion(struct top_scheduler_state *sched)
{
    doca_error_t result;
    doca_error_t dma_result;
    union doca_data user_data;
    int processed = 0;

    for(int i = 0; i < LOOP_CNT_DMA_FINISH; ++i) {
        user_data.ptr = NULL;
        dma_result = DOCA_SUCCESS;
        result = dma_grab_completion(&(sched->ctx->dma_state), &dma_result, &user_data);
        if(result == DOCA_ERROR_AGAIN) {
            break;
        }

        (void)top_scheduler_handle_dma_completion(sched, dma_result,
            (struct dma_task_data_t *)user_data.ptr);
        ++processed;
    }

    return processed;
}

static int
top_scheduler_submit_dma_task(struct top_scheduler_state *sched, struct dma_task_t *task)
{
    doca_error_t result;

    result = dma_submit_task(&(sched->ctx->dma_state), task->src_addr, task->dst_addr,
        task->size, task->src_mmap, task->dst_mmap,
        (union doca_data){.ptr = task->data});
    if(result == DOCA_SUCCESS) {
        rte_mempool_put(sched->ctx->dma_task_pool, task);
        return 0;
    }

    if(result == DOCA_ERROR_AGAIN || result == DOCA_ERROR_NO_MEMORY) {
        return 1;
    }

    DOCA_LOG_ERR("DMA submit failed permanently: %s", doca_error_get_descr(result));
    top_scheduler_handle_dma_completion(sched, result,
        (struct dma_task_data_t *)task->data);
    rte_mempool_put(sched->ctx->dma_task_pool, task);
    return -1;
}

static int
top_scheduler_submit_dma(struct top_scheduler_state *sched)
{
    struct dma_task_t *task;
    int submitted = 0;
    int ret;

    for(int i = 0; i < LOOP_CNT_DMA_SUBMIT; ++i) {
        if(rte_ring_dequeue(sched->ctx->dma_ring, (void **)&task) != 0) {
            break;
        }
        ret = top_scheduler_submit_dma_task(sched, task);
        if(ret == 0) {
            ++submitted;
        } else if(ret > 0) {
            rte_ring_enqueue(sched->ctx->dma_ring, task);
            break;
        }
    }

    return submitted;
}


/*
 * Fold this interval's raw counters into the environment estimates and let the
 * controller act on them.
 *
 * Everything here is observed.  Nothing reads rnet.rate_limit_bytes_per_sec or
 * any other setting that describes a condition somebody imposed: when a
 * limiter is active the sender simply stays backlogged, so the rate it
 * achieves is the limit, and it shows up here as a measurement like any other.
 */

/*
 * Notice a shuffle that has stopped moving while streams are still open.
 *
 * RNET reports an asynchronous send failure only to the log: the block is
 * gone, the reducer's per-mapper counter never fills, and it waits forever.
 * The DPU has no notion of the round being over -- it runs until it is
 * signalled -- so nothing else would ever notice.
 *
 * "Finished" and "stuck" are distinguished by whether any reducer has seen
 * some of its mapper streams but not all of them.  Once every stream has
 * closed the watchdog disarms, and an idle DPU waiting to be shut down is not
 * reported as a failure.
 */
static void
top_scheduler_check_progress(top_ctx_t *ctx, uint64_t now_ns,
    uint64_t *last_signal, uint64_t *last_change_ns)
{
    uint64_t timeout_ns;
    uint64_t signal;
    int incomplete = 0;

    if(ctx->config.watchdog.stall_timeout_ms == 0) {
        return;
    }
    timeout_ns = (uint64_t)ctx->config.watchdog.stall_timeout_ms * 1000000ULL;

    /* Anything that must keep advancing while there is work left. */
    signal = atomic_load_explicit(&ctx->watchdog_progress, memory_order_relaxed) +
        rnet_get_completed_bytes();

    if(signal != *last_signal) {
        *last_signal = signal;
        *last_change_ns = now_ns;
        return;
    }
    if(*last_change_ns == 0 || now_ns - *last_change_ns < timeout_ns) {
        return;
    }

    for(int rid = 0; rid < ctx->num_reducer; ++rid) {
        int done = __atomic_load_n(&ctx->read_completed_flows[rid], __ATOMIC_ACQUIRE);

        if(done > 0 && done < ctx->num_mapper) {
            DOCA_LOG_ERR("Watchdog: rid=%d has %d of %d mapper streams after "
                "%u ms without progress", rid, done, ctx->num_mapper,
                ctx->config.watchdog.stall_timeout_ms);
            ++incomplete;
        }
    }

    if(incomplete == 0) {
        /* Quiet, but nothing is outstanding: the round is done and the DPU is
         * waiting to be shut down.  Stop re-checking until something moves. */
        *last_change_ns = now_ns;
        return;
    }

    DOCA_LOG_ERR("Watchdog: %d reducer(s) stalled with streams still open; "
        "a block was most likely lost to an RNET send failure. Aborting "
        "rather than waiting forever.", incomplete);
    ctx->force_quit = 1;
}

static void
top_scheduler_alpha_tick(top_ctx_t *ctx)
{
    alpha_environment_t env;
    struct timespec now;
    uint64_t now_ns;
    uint64_t wall_ns;
    uint64_t idle_ns;
    uint64_t workers;
    uint64_t worker_idle_ns;

    clock_gettime(CLOCK_MONOTONIC, &now);
    now_ns = (uint64_t)now.tv_sec * UINT64_C(1000000000) + (uint64_t)now.tv_nsec;

    /* Current network busy-time approximation. TX idle accounting does not
     * cover all in-flight/connecting waits and is published after sleep;
     * see KNOWN_ISSUES 1.10. The constant offset between monotonic time and
     * the RNET idle counter's origin cancels in consecutive differences. */
    wall_ns = now_ns;
    idle_ns = rnet_get_tx_idle_ns();
    if(idle_ns > wall_ns) {
        idle_ns = wall_ns;
    }

    /* Current stage-busy estimate: wall time minus average recorded worker
     * idle time. This includes forwarding, reducer work and blocked sends;
     * it is not isolated mapper aggregation capacity (KNOWN_ISSUES 1.3).
     * Summed worker idle is divided onto one wall-clock timeline. */
    workers = (ctx->worker_cnt > 0) ? (uint64_t)ctx->worker_cnt : 1;
    worker_idle_ns = top_observation_read(&ctx->obs.worker_idle_ns) / workers;

    memset(&env, 0, sizeof(env));
    top_mapper_snapshot_t mapper = top_observation_mapper_snapshot(&ctx->obs);
    alpha_estimators_observe(&ctx->alpha_estimators,
        rnet_get_completed_payload_bytes(), wall_ns - idle_ns,
        top_observation_read(&ctx->obs.host_to_dpu_bytes),
        mapper.selected_bytes,
        (worker_idle_ns < now_ns) ? now_ns - worker_idle_ns : 0,
        top_observation_read(&ctx->obs.mapper_output_bytes),
        now_ns, &env);

    alpha_controller_tick(&ctx->alpha_controller, rnet_get_pending_payload_bytes(),
        &env);
}

int
top_scheduler_run(top_ctx_t *ctx)
{
    struct top_scheduler_state sched;
    uint64_t prev_tsc;
    uint64_t cur_tsc;
    uint64_t drain_tsc;
    uint64_t alpha_prev_tsc;
    uint64_t alpha_interval_tsc;
    uint64_t watchdog_signal = 0;
    uint64_t watchdog_change_ns = 0;

    if(ctx == NULL) {
        return -1;
    }

    memset(&sched, 0, sizeof(sched));
    sched.ctx = ctx;

    prev_tsc = rte_rdtsc();
    alpha_prev_tsc = prev_tsc;
    drain_tsc = (rte_get_tsc_hz() + 1000000ULL - 1ULL) / 1000000ULL *
        LOOP_CHECK_INTERVAL_US;
    alpha_interval_tsc = (rte_get_tsc_hz() + 999ULL) / 1000ULL *
        (uint64_t)ctx->config.alpha.control_interval_ms;

    while(!ctx->force_quit) {
        top_scheduler_progress_cc(&sched);
        if(top_scheduler_poll_host(&sched) < 0) {
            continue;
        }
        (void)top_scheduler_process_pending_work(&sched);
        (void)top_scheduler_process_pending_writes(&sched);
        (void)top_scheduler_submit_dma(&sched);
        (void)top_scheduler_poll_dma_completion(&sched);

        if(ctx->config.enable_spill_back) {
            if(ctx->topology != NULL) {
                (void)spill_back_retrieve(ctx);
            }
        }

        (void)top_scheduler_process_pending_work(&sched);
        if(top_scheduler_flush_wait(&sched, false) < 0) {
            continue;
        }
        if(top_scheduler_flush_free(&sched, false) < 0) {
            continue;
        }
        cur_tsc = rte_rdtsc();
        if(cur_tsc - alpha_prev_tsc >= alpha_interval_tsc) {
            if(ctx->config.trace.enable) top_scheduler_alpha_tick(ctx);
            if(ctx->config.watchdog.stall_timeout_ms) {
                struct timespec now;
                clock_gettime(CLOCK_MONOTONIC, &now);
                uint64_t now_ns = (uint64_t)now.tv_sec * UINT64_C(1000000000) +
                    (uint64_t)now.tv_nsec;
                top_scheduler_check_progress(ctx, now_ns, &watchdog_signal,
                    &watchdog_change_ns);
            }
            alpha_prev_tsc = cur_tsc;
        }
        if(cur_tsc - prev_tsc > drain_tsc) {
            if(top_scheduler_flush_wait(&sched, true) < 0) {
                continue;
            }
            if(top_scheduler_flush_free(&sched, true) < 0) {
                continue;
            }
            prev_tsc = cur_tsc;
        }
    }

    if(!sched.control_plane_failed && ctx->cc_state.conn_error == DOCA_SUCCESS) {
        (void)top_scheduler_flush_wait(&sched, true);
        (void)top_scheduler_flush_free(&sched, true);
        top_scheduler_progress_cc(&sched);
    }
    top_scheduler_destroy_state(&sched);
    return 0;
}

int
top_scheduler_run_arg(void *arg)
{
    struct top_scheduler_args *scheduler_args = (struct top_scheduler_args *)arg;

    if(scheduler_args == NULL) {
        return -1;
    }

    return top_scheduler_run(scheduler_args->ctx);
}
