#ifndef TOP_HOST_WITH_DOCA
#define TOP_HOST_WITH_DOCA 1
#endif
#include <arpa/inet.h>
#if TOP_HOST_WITH_DOCA
#include <doca_log.h>
#include <doca_error.h>
#include <doca_mmap.h>
#endif
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netinet/in.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#include <aggregator/aggregator_array.h>
#include <aggregator/kv_generator.h>
#include <operators/generator.h>
#include <block_counter/block_counter.h>
#include <block_metadata.h>
#include <configure/top_config_parser.h>
#include <coordination/run_control.h>
#include <validation/reference.h>
#include <kv_pair/kv_pair.h>
#if TOP_HOST_WITH_DOCA
#include <lib_wrappers/cc_common.h>
#include <lib_wrappers/dma_common.h>
#include <lib_wrappers/doca_core_common.h>
#endif
#include <mempool/mempool.h>
#include <msg.h>
#include <partitioner/partitioner.h>
#include <sorter/sorter_array.h>
#include <statistics/statistics.h>
#include <top_ctx.h>

#ifndef TOP_HOST_WITH_DOCA
#define TOP_HOST_WITH_DOCA 1
#endif

typedef struct block_queue_node {
    struct block_metadata_t *block;
    struct block_queue_node *next;
} block_queue_node_t;

typedef struct block_queue {
    pthread_mutex_t mutex;
    pthread_cond_t cond;
    block_queue_node_t *head;
    block_queue_node_t *tail;
    bool closed;
} block_queue_t;

typedef struct result_buffer {
    kv_pair_t *pairs;
    size_t count;
    size_t capacity;
} result_buffer_t;

struct runtime;

typedef struct reducer_runtime {
    int global_rid;
    int local_index;
    result_buffer_t buffer;
    top_topk_t topk;
    top_skyline_sort_t skyline;
} reducer_runtime_t;

typedef struct worker_runtime {
    struct runtime *rt;
    top_worker_plan_t *plan;
} worker_runtime_t;

typedef struct tcp_peer_conn {
    struct runtime *rt;
    int node_id;
    int fd;
    pthread_t recv_thread;
    pthread_mutex_t send_mutex;
    bool recv_thread_started;
} tcp_peer_conn_t;

typedef struct tcp_transport {
    struct runtime *rt;
    int listener_fd;
    tcp_peer_conn_t *peers;
    size_t num_peers;
    bool initialized;
    bool stop;
} tcp_transport_t;

typedef struct dpu_write_req {
    void *addr;
    size_t size;
    struct dpu_write_req *next;
} dpu_write_req_t;

typedef struct dpu_free_req {
    void *addr;
    struct dpu_free_req *next;
} dpu_free_req_t;

typedef struct dpu_transport {
    struct runtime *rt;
    pthread_t thread;
    pthread_mutex_t mutex;
    pthread_cond_t cond;
    dpu_write_req_t *write_head;
    dpu_write_req_t *write_tail;
    dpu_free_req_t *free_head;
    dpu_free_req_t *free_tail;
    bool mutex_initialized;
    bool cond_initialized;
    bool thread_started;
    bool initialized;
    bool stop;
} dpu_transport_t;

typedef struct host_reducer_pacer {
    pthread_mutex_t mutex;
    bool initialized;
    uint64_t rate_pairs_per_sec;
    uint64_t burst_pairs;
    long double tokens;
    uint64_t last_ns;
} host_reducer_pacer_t;

typedef struct runtime {
    top_ctx_t ctx;
    block_queue_t *worker_queues;
    worker_runtime_t *workers;
    reducer_runtime_t *reducers;
    tcp_transport_t tcp;
    dpu_transport_t dpu;
    top_statistics_t stats;
    host_reducer_pacer_t reducer_pacer;
    host_reducer_pacer_t input_pacer;
    FILE *run_log_fp;
    top_run_control_t control;
    uint64_t build_setup_ns;
    uint64_t result_ready_ns;
    int workload_done;
} runtime_t;

typedef struct mapper_compute_state {
    runtime_t *rt;
    int mid;
    block_counter_send_t *send_counters;
    bool *flow_sent;
    aggregator_array_t *aggregator;
    sorter_array_t *sorter;
} mapper_compute_state_t;

static runtime_t *g_runtime;
static volatile sig_atomic_t shutdown_requested;

static uint64_t
host_monotonic_ns(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * UINT64_C(1000000000) + (uint64_t)ts.tv_nsec;
}

static int
host_pacer_init(host_reducer_pacer_t *pacer, uint64_t rate,
    uint64_t burst)
{
    if(pthread_mutex_init(&pacer->mutex, NULL) != 0) return -1;
    pacer->initialized = true;
    pacer->rate_pairs_per_sec = rate;
    pacer->burst_pairs = burst;
    pacer->tokens = (long double)burst;
    pacer->last_ns = host_monotonic_ns();
    return 0;
}

static uint64_t
host_pacer_acquire(runtime_t *rt, host_reducer_pacer_t *pacer,
    uint64_t units)
{
    uint64_t wait_start = 0;

    if(!pacer->initialized || pacer->rate_pairs_per_sec == 0 || units == 0)
        return 0;
    for(;;) {
        uint64_t now;
        uint64_t elapsed;
        uint64_t wait_ns;
        long double deficit;
        struct timespec delay;

        pthread_mutex_lock(&pacer->mutex);
        now = host_monotonic_ns();
        elapsed = now - pacer->last_ns;
        pacer->tokens += (long double)elapsed *
            (long double)pacer->rate_pairs_per_sec / 1000000000.0L;
        if(pacer->tokens > (long double)pacer->burst_pairs)
            pacer->tokens = (long double)pacer->burst_pairs;
        pacer->last_ns = now;
        if(rt->ctx.force_quit) {
            pthread_mutex_unlock(&pacer->mutex);
            return UINT64_MAX;
        }
        if(pacer->tokens >= (long double)units) {
            pacer->tokens -= (long double)units;
            pthread_mutex_unlock(&pacer->mutex);
            return wait_start == 0 ? 0 : host_monotonic_ns() - wait_start;
        }
        deficit = (long double)units - pacer->tokens;
        wait_ns = (uint64_t)(deficit * 1000000000.0L /
            (long double)pacer->rate_pairs_per_sec);
        if(wait_ns == 0) wait_ns = 1;
        if(wait_start == 0) wait_start = now;
        pthread_mutex_unlock(&pacer->mutex);

        delay.tv_sec = (time_t)(wait_ns / UINT64_C(1000000000));
        delay.tv_nsec = (long)(wait_ns % UINT64_C(1000000000));
        while(nanosleep(&delay, &delay) != 0 && errno == EINTR) {}
    }
}

static int
host_reducer_pacer_init(runtime_t *rt)
{
    uint64_t burst = rt->ctx.config.host_reducer.rate_limit_burst_pairs;

    if(burst == 0 || burst < rt->ctx.max_kv_per_block)
        burst = rt->ctx.max_kv_per_block;
    return host_pacer_init(&rt->reducer_pacer,
        rt->ctx.config.host_reducer.rate_limit_pairs_per_sec, burst);
}

static int
host_input_pacer_init(runtime_t *rt)
{
    uint64_t burst = rt->ctx.config.host_input.rate_limit_burst_bytes;

    /* A burst smaller than one block could never admit a block at all. */
    if(burst < rt->ctx.config.block_size) {
        burst = rt->ctx.config.block_size;
    }
    return host_pacer_init(&rt->input_pacer,
        rt->ctx.config.host_input.rate_limit_bytes_per_sec, burst);
}

static uint64_t
host_reducer_pacer_acquire(runtime_t *rt, uint64_t pairs)
{
    return host_pacer_acquire(rt, &rt->reducer_pacer, pairs);
}

static int
transport_send_block(runtime_t *rt, struct block_metadata_t *block_meta);


static void
runtime_log(runtime_t *rt, const char *level, const char *fmt, ...)
{
    va_list ap;
    struct timespec ts;
    char time_buf[64];
    struct tm tm_buf;
    size_t len;

    if(rt == NULL || rt->run_log_fp == NULL || level == NULL || fmt == NULL) {
        return;
    }

    if(clock_gettime(CLOCK_REALTIME, &ts) != 0 ||
        localtime_r(&(ts.tv_sec), &tm_buf) == NULL) {
        snprintf(time_buf, sizeof(time_buf), "n/a");
    } else {
        len = strftime(time_buf, sizeof(time_buf), "%Y-%m-%d %H:%M:%S",
            &tm_buf);
        if(len == 0 || len >= sizeof(time_buf)) {
            snprintf(time_buf, sizeof(time_buf), "n/a");
        } else {
            snprintf(time_buf + len, sizeof(time_buf) - len, ".%09ld",
                ts.tv_nsec);
        }
    }

    fprintf(rt->run_log_fp, "[%s][%s] ", time_buf, level);
    va_start(ap, fmt);
    vfprintf(rt->run_log_fp, fmt, ap);
    va_end(ap);
    fputc('\n', rt->run_log_fp);
    fflush(rt->run_log_fp);
}

#if TOP_HOST_WITH_DOCA
static int
analysis_block_logs_enabled(const runtime_t *rt)
{
    return rt != NULL &&
        rt->ctx.config.analysis.log_level >= TOP_ANALYSIS_LOG_BLOCK;
}

static size_t
analysis_block_total_size(const struct block_metadata_t *block_meta)
{
    if(block_meta == NULL) {
        return 0;
    }

    return sizeof(*block_meta) + block_meta->size;
}

static void
analysis_block_flags_string(uint32_t flags, char *buf, size_t buf_size)
{
    int written;

    if(buf == NULL || buf_size == 0) {
        return;
    }

    if(flags == 0) {
        snprintf(buf, buf_size, "NONE");
        return;
    }

    written = snprintf(buf, buf_size, "%s%s",
        (flags & BLOCK_META_FLAG_FIN) ? "FIN" : "",
        (flags & BLOCK_META_FLAG_BYPASS) ?
            ((flags & BLOCK_META_FLAG_FIN) ? "|BYPASS" : "BYPASS") : "");
    if(written < 0 || (size_t)written >= buf_size) {
        buf[buf_size - 1] = '\0';
    }
}

static const char *
analysis_block_state_name(enum block_state_t state)
{
    switch(state) {
    case BLOCK_PARTITIONED:
        return "PARTITIONED";
    case BLOCK_LOCAL_AGGREGATE_DUMP:
        return "LOCAL_AGGREGATE_DUMP";
    case BLOCK_TRANSFERRED:
        return "TRANSFERRED";
    case BLOCK_REMOTE_AGGREGATE_DUMP:
        return "REMOTE_AGGREGATE_DUMP";
    case BLOCK_SPILLED_BACK:
        return "SPILLED_BACK";
    case BLOCK_SPILLED_RETRIEVE:
        return "SPILLED_RETRIEVE";
    default:
        return "UNKNOWN";
    }
}

static void
analysis_log_block_event(runtime_t *rt, const char *event,
    const struct block_metadata_t *block_meta)
{
    char flag_buf[32];

    if(!analysis_block_logs_enabled(rt) || event == NULL || block_meta == NULL) {
        return;
    }

    analysis_block_flags_string(block_meta->flag, flag_buf, sizeof(flag_buf));
    runtime_log(rt, "INFO",
        "ANL evt=%s sid=%d mid=%d rid=%d bid=%d kv=%d total=%zu state=%s flag=0x%x flags=%s",
        event, block_meta->sid, block_meta->mid, block_meta->rid,
        block_meta->bid, block_meta->num_kv,
        analysis_block_total_size(block_meta),
        analysis_block_state_name(block_meta->state),
        block_meta->flag, flag_buf);
}
#endif

static void
top_signal_handler(int signo)
{
    (void)signo;
    shutdown_requested = 1;

    if(g_runtime != NULL) {
        g_runtime->ctx.force_quit = 1;
    }
}

static int
reduce_sum_default(int old_val, int new_val)
{
    return old_val + new_val;
}

static void
sleep_brief(void)
{
    struct timespec ts;

    ts.tv_sec = 0;
    ts.tv_nsec = 1000000L;
    nanosleep(&ts, NULL);
}

#if TOP_HOST_WITH_DOCA
static void
timespec_add_ns(struct timespec *ts, long ns)
{
    if(ts == NULL) {
        return;
    }

    ts->tv_nsec += ns;
    while(ts->tv_nsec >= 1000000000L) {
        ts->tv_nsec -= 1000000000L;
        ++ts->tv_sec;
    }
}
#endif

static char *
dup_string_or_default(const char *value, const char *fallback)
{
    const char *src;
    char *dup;
    size_t len;

    src = (value != NULL && value[0] != '\0') ? value : fallback;
    if(src == NULL) {
        return NULL;
    }

    len = strlen(src) + 1;
    dup = (char *)malloc(len);
    if(dup == NULL) {
        return NULL;
    }
    memcpy(dup, src, len);
    return dup;
}

static int
mkdir_p(const char *path)
{
    char *dup;
    char *p;

    if(path == NULL || *path == '\0') {
        return -1;
    }

    dup = strdup(path);
    if(dup == NULL) {
        return -1;
    }

    for(p = dup + 1; *p != '\0'; ++p) {
        if(*p == '/') {
            *p = '\0';
            if(mkdir(dup, 0777) != 0 && errno != EEXIST) {
                free(dup);
                return -1;
            }
            *p = '/';
        }
    }

    if(mkdir(dup, 0777) != 0 && errno != EEXIST) {
        free(dup);
        return -1;
    }

    free(dup);
    return 0;
}

static size_t
block_total_size(const struct block_metadata_t *block_meta)
{
    return sizeof(*block_meta) + block_meta->size;
}

static int
result_buffer_append(result_buffer_t *buffer, const kv_pair_t *pairs, size_t count)
{
    kv_pair_t *new_pairs;
    size_t new_capacity;

    if(buffer == NULL || count == 0) {
        return 0;
    }

    if(buffer->count + count <= buffer->capacity) {
        memcpy(buffer->pairs + buffer->count, pairs, count * sizeof(*pairs));
        buffer->count += count;
        return 0;
    }

    new_capacity = (buffer->capacity == 0) ? 1024 : buffer->capacity;
    while(new_capacity < buffer->count + count) {
        new_capacity *= 2;
    }

    new_pairs = (kv_pair_t *)realloc(buffer->pairs,
        new_capacity * sizeof(*new_pairs));
    if(new_pairs == NULL) {
        return -1;
    }

    buffer->pairs = new_pairs;
    buffer->capacity = new_capacity;
    memcpy(buffer->pairs + buffer->count, pairs, count * sizeof(*pairs));
    buffer->count += count;
    return 0;
}

static void
result_buffer_destroy(result_buffer_t *buffer)
{
    if(buffer == NULL) {
        return;
    }

    free(buffer->pairs);
    memset(buffer, 0, sizeof(*buffer));
}

static int
block_queue_init(block_queue_t *queue)
{
    if(queue == NULL) {
        return -1;
    }

    memset(queue, 0, sizeof(*queue));
    if(pthread_mutex_init(&(queue->mutex), NULL) != 0) {
        return -1;
    }
    if(pthread_cond_init(&(queue->cond), NULL) != 0) {
        pthread_mutex_destroy(&(queue->mutex));
        return -1;
    }

    return 0;
}

static void
block_queue_close(block_queue_t *queue)
{
    if(queue == NULL) {
        return;
    }

    pthread_mutex_lock(&(queue->mutex));
    queue->closed = true;
    pthread_cond_broadcast(&(queue->cond));
    pthread_mutex_unlock(&(queue->mutex));
}

static void
block_queue_destroy(block_queue_t *queue)
{
    block_queue_node_t *node;
    block_queue_node_t *next;

    if(queue == NULL) {
        return;
    }

    pthread_mutex_lock(&(queue->mutex));
    node = queue->head;
    queue->head = NULL;
    queue->tail = NULL;
    pthread_mutex_unlock(&(queue->mutex));

    while(node != NULL) {
        next = node->next;
        free(node->block);
        free(node);
        node = next;
    }

    pthread_cond_destroy(&(queue->cond));
    pthread_mutex_destroy(&(queue->mutex));
}

static int
block_queue_push(block_queue_t *queue, struct block_metadata_t *block)
{
    block_queue_node_t *node;

    if(queue == NULL || block == NULL) {
        return -1;
    }

    node = (block_queue_node_t *)calloc(1, sizeof(*node));
    if(node == NULL) {
        return -1;
    }
    node->block = block;

    pthread_mutex_lock(&(queue->mutex));
    if(queue->closed) {
        pthread_mutex_unlock(&(queue->mutex));
        free(node);
        return -1;
    }

    if(queue->tail != NULL) {
        queue->tail->next = node;
    } else {
        queue->head = node;
    }
    queue->tail = node;
    pthread_cond_signal(&(queue->cond));
    pthread_mutex_unlock(&(queue->mutex));
    return 0;
}

static struct block_metadata_t *
block_queue_pop(block_queue_t *queue, volatile sig_atomic_t *stop_flag)
{
    block_queue_node_t *node;
    struct block_metadata_t *block;

    if(queue == NULL) {
        return NULL;
    }

    pthread_mutex_lock(&(queue->mutex));
    while(queue->head == NULL && !queue->closed &&
        (stop_flag == NULL || !*stop_flag)) {
        pthread_cond_wait(&(queue->cond), &(queue->mutex));
    }

    if(queue->head == NULL) {
        pthread_mutex_unlock(&(queue->mutex));
        return NULL;
    }

    node = queue->head;
    queue->head = node->next;
    if(queue->head == NULL) {
        queue->tail = NULL;
    }
    pthread_mutex_unlock(&(queue->mutex));

    block = node->block;
    free(node);
    return block;
}

static int
pin_thread_to_cpu(int cpu_core)
{
#ifdef __linux__
    cpu_set_t set;

    if(cpu_core < 0) {
        return -1;
    }

    CPU_ZERO(&set);
    CPU_SET((unsigned int)cpu_core, &set);
    return pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
#else
    (void)cpu_core;
    return 0;
#endif
}

static int
validate_block(const runtime_t *rt, const struct block_metadata_t *block_meta,
    int allow_mid_minus_one)
{
    if(rt == NULL || block_meta == NULL) {
        return -1;
    }

    if(block_meta->rid < 0 || block_meta->rid >= rt->ctx.num_reducer) {
        return -1;
    }
    if(!allow_mid_minus_one) {
        if(block_meta->mid < 0 || block_meta->mid >= rt->ctx.num_mapper) {
            return -1;
        }
    } else if(block_meta->mid < -1 || block_meta->mid >= rt->ctx.num_mapper) {
        return -1;
    }

    if(block_total_size(block_meta) > rt->ctx.config.block_size) {
        return -1;
    }
    if(block_meta->size != (size_t)block_meta->num_kv * sizeof(kv_pair_t)) {
        return -1;
    }
    return 0;
}

static int
dispatch_block_to_worker(runtime_t *rt, struct block_metadata_t *block_meta)
{
    int worker_id;
    int local_index;

    if(rt == NULL || block_meta == NULL) {
        return -1;
    }

    local_index = rt->ctx.reducer_local_index[block_meta->rid];
    if(local_index < 0 || (size_t)local_index >= rt->ctx.num_local_reducer) {
        return -1;
    }

    worker_id = rt->ctx.reducer_owner_worker[block_meta->rid];
    if(worker_id < 0 || worker_id >= rt->ctx.worker_count) {
        return -1;
    }

    return block_queue_push(&(rt->worker_queues[worker_id]), block_meta);
}

static struct block_metadata_t *
make_empty_fin_block(const runtime_t *rt, int mid, int rid,
    block_counter_send_t *flow_counters)
{
    struct block_metadata_t *block_meta;

    if(rt == NULL || flow_counters == NULL) {
        return NULL;
    }

    block_meta = (struct block_metadata_t *)calloc(1,
        (size_t)rt->ctx.config.block_size);
    if(block_meta == NULL) {
        return NULL;
    }

    block_meta->sid = rt->ctx.sid;
    block_meta->mid = mid;
    block_meta->rid = rid;
    block_meta->state = BLOCK_PARTITIONED;
    block_meta->bid = block_counter_send_next(&(flow_counters[rid]));
    block_meta->flag = BLOCK_META_FLAG_FIN;
    return block_meta;
}

static kv_pair_t *
mapper_input_base(const runtime_t *rt, int mid, size_t *count_out)
{
    int local_index;
    size_t offset;

    if(count_out != NULL) {
        *count_out = 0;
    }

    if(rt == NULL || mid < 0 || mid >= rt->ctx.num_mapper) {
        return NULL;
    }

    local_index = rt->ctx.mapper_local_index[mid];
    if(local_index < 0) {
        return NULL;
    }

    offset = (size_t)local_index *
        (size_t)rt->ctx.config.input.pairs_per_mapper;
    if(count_out != NULL) {
        *count_out = (size_t)rt->ctx.config.input.pairs_per_mapper;
    }
    return rt->ctx.input_data + offset;
}

static bool
mapper_host_compute_enabled(const runtime_t *rt)
{
    return rt != NULL && rt->ctx.config.enable_host_mapper_compute &&
        rt->ctx.config.host_mapper_computation_ratio > 0.0 &&
        (rt->ctx.config.mode == TOP_MODE_REDUCE ||
            rt->ctx.config.mode == TOP_MODE_DISTINCT ||
            rt->ctx.config.mode == TOP_MODE_SORT ||
            rt->ctx.config.mode == TOP_MODE_FILTER || top_query_mode(rt->ctx.config.mode));
}

static void
assign_send_bid(struct block_metadata_t *block_meta,
    block_counter_send_t *flow_counter, bool is_fin)
{
    if(block_meta == NULL || flow_counter == NULL) {
        return;
    }

    block_meta->bid = block_counter_send_next(flow_counter);
    if(is_fin) {
        block_meta->flag |= BLOCK_META_FLAG_FIN;
    } else {
        block_meta->flag &= ~BLOCK_META_FLAG_FIN;
    }
}

static int
send_pairs_as_blocks(runtime_t *rt, int mid, int rid,
    block_counter_send_t *flow_counters, const kv_pair_t *pairs, size_t count,
    bool mark_last_fin, bool *sent_any)
{
    size_t offset;

    if(rt == NULL || flow_counters == NULL) {
        return -1;
    }

    if(count == 0) {
        if(!mark_last_fin) {
            return 0;
        }

        struct block_metadata_t *empty_block = make_empty_fin_block(rt, mid, rid,
            flow_counters);
        if(empty_block == NULL || transport_send_block(rt, empty_block) < 0)
            return -1;
        if(sent_any != NULL) {
            *sent_any = true;
        }
        return 0;
    }

    offset = 0;
    while(offset < count) {
        struct block_metadata_t *block_meta;
        kv_pair_t *payload;
        size_t chunk;
        bool is_last;

        chunk = count - offset;
        if(chunk > rt->ctx.max_kv_per_block) {
            chunk = (size_t)rt->ctx.max_kv_per_block;
        }
        is_last = (offset + chunk == count);

        block_meta = (struct block_metadata_t *)calloc(1,
            (size_t)rt->ctx.config.block_size);
        if(block_meta == NULL) {
            return -1;
        }

        block_meta->sid = rt->ctx.sid;
        block_meta->mid = mid;
        block_meta->rid = rid;
        block_meta->state = BLOCK_PARTITIONED;
        block_meta->num_kv = (int)chunk;
        block_meta->size = chunk * sizeof(kv_pair_t);
        assign_send_bid(block_meta, &(flow_counters[rid]),
            mark_last_fin && is_last);

        payload = (kv_pair_t *)(block_meta + 1);
        memcpy(payload, pairs + offset, chunk * sizeof(*payload));
        if(transport_send_block(rt, block_meta) < 0) return -1;
        if(sent_any != NULL) {
            *sent_any = true;
        }
        offset += chunk;
    }

    return 0;
}

static int
mapper_aggr_bucket_hint(const runtime_t *rt)
{
    int hint;
    int reducers;

    if(rt == NULL || rt->ctx.num_reducer <= 0) {
        return 17;
    }

    reducers = rt->ctx.num_reducer;
    hint = rt->ctx.config.input.distinct_keys;
    if(hint <= 0) {
        hint = rt->ctx.config.input.pairs_per_mapper;
    }
    if(hint <= 0) {
        hint = 17;
    }

    hint = hint / reducers;
    if(hint < 17) {
        hint = 17;
    }
    return hint;
}

static void
normalize_mapper_aggr_config(const runtime_t *rt, aggregator_array_config_t *cfg)
{
    int base_hint;

    if(rt == NULL || cfg == NULL) {
        return;
    }

    base_hint = mapper_aggr_bucket_hint(rt);

    cfg->nrows = 1;
    cfg->ncols = rt->ctx.num_reducer;
    cfg->op_mode = (rt->ctx.config.mode == TOP_MODE_DISTINCT) ?
        AGGR_OP_DISTINCT : AGGR_OP_REDUCE;
    if(rt->ctx.config.mode == TOP_MODE_REDUCE && cfg->reduce_fn == NULL) {
        cfg->reduce_fn = reduce_sum_default;
    }

    switch(cfg->type) {
    case AGGR_HASHMAP_UNLIMITED:
        if(cfg->hm_num_buckets <= 0) {
            cfg->hm_num_buckets = base_hint * 2 + 1;
        }
        cfg->hm_max_entries = 0;
        break;
    case AGGR_HASHMAP_STABLE:
    case AGGR_HASHMAP_FLUSH:
        if(cfg->hm_max_entries <= 0) {
            cfg->hm_max_entries = base_hint;
        }
        if(cfg->hm_num_buckets <= 0) {
            cfg->hm_num_buckets = cfg->hm_max_entries * 2 + 1;
        }
        break;
    case AGGR_ARRAY_FIFO:
        if(cfg->arr_table_size <= 0) {
            cfg->arr_table_size = base_hint;
        }
        break;
    case AGGR_ARRAY_CMS:
        if(cfg->arr_table_size <= 0) {
            cfg->arr_table_size = base_hint;
        }
        if(cfg->cms_depth <= 0) {
            cfg->cms_depth = 2;
        }
        if(cfg->cms_width <= 0) {
            cfg->cms_width = base_hint;
        }
        if(cfg->cms_estimate_interval <= 0) {
            cfg->cms_estimate_interval = 128;
        }
        break;
    case AGGR_ARRAY_GLOBAL_CMS:
        if(cfg->arr_table_size <= 0) {
            cfg->arr_table_size = base_hint;
        }
        if(cfg->gcms_depth <= 0) {
            cfg->gcms_depth = 2;
        }
        if(cfg->gcms_width <= 0) {
            cfg->gcms_width = base_hint * rt->ctx.num_reducer;
        }
        if(cfg->gcms_estimate_interval <= 0) {
            cfg->gcms_estimate_interval = 128;
        }
        break;
    }
}

static void
normalize_reducer_aggr_config(const runtime_t *rt, aggregator_array_config_t *cfg)
{
    int base_hint;

    if(rt == NULL || cfg == NULL) {
        return;
    }

    base_hint = mapper_aggr_bucket_hint(rt);
    cfg->nrows = 1;
    cfg->ncols = (int)rt->ctx.num_local_reducer;
    cfg->op_mode = (rt->ctx.config.mode == TOP_MODE_DISTINCT) ?
        AGGR_OP_DISTINCT : AGGR_OP_REDUCE;
    if(rt->ctx.config.mode == TOP_MODE_REDUCE && cfg->reduce_fn == NULL) {
        cfg->reduce_fn = reduce_sum_default;
    }

    switch(cfg->type) {
    case AGGR_HASHMAP_UNLIMITED:
        if(cfg->hm_num_buckets <= 0) {
            cfg->hm_num_buckets = rt->ctx.config.input.distinct_keys * 2 + 1;
            if(cfg->hm_num_buckets < 17) {
                cfg->hm_num_buckets = 17;
            }
        }
        cfg->hm_max_entries = 0;
        break;
    case AGGR_HASHMAP_STABLE:
    case AGGR_HASHMAP_FLUSH:
        if(cfg->hm_max_entries <= 0) {
            cfg->hm_max_entries = base_hint;
        }
        if(cfg->hm_num_buckets <= 0) {
            cfg->hm_num_buckets = cfg->hm_max_entries * 2 + 1;
        }
        break;
    case AGGR_ARRAY_FIFO:
        if(cfg->arr_table_size <= 0) {
            cfg->arr_table_size = base_hint;
        }
        break;
    case AGGR_ARRAY_CMS:
        if(cfg->arr_table_size <= 0) {
            cfg->arr_table_size = base_hint;
        }
        if(cfg->cms_depth <= 0) {
            cfg->cms_depth = 2;
        }
        if(cfg->cms_width <= 0) {
            cfg->cms_width = base_hint;
        }
        if(cfg->cms_estimate_interval <= 0) {
            cfg->cms_estimate_interval = 128;
        }
        break;
    case AGGR_ARRAY_GLOBAL_CMS:
        if(cfg->arr_table_size <= 0) {
            cfg->arr_table_size = base_hint;
        }
        if(cfg->gcms_depth <= 0) {
            cfg->gcms_depth = 2;
        }
        if(cfg->gcms_width <= 0) {
            cfg->gcms_width = base_hint * (int)rt->ctx.num_local_reducer;
        }
        if(cfg->gcms_estimate_interval <= 0) {
            cfg->gcms_estimate_interval = 128;
        }
        break;
    }
}

static int
mapper_compute_init(runtime_t *rt, int mid, block_counter_send_t *send_counters,
    mapper_compute_state_t *state)
{
    aggregator_array_config_t cfg;

    if(rt == NULL || send_counters == NULL || state == NULL) {
        return -1;
    }

    memset(state, 0, sizeof(*state));
    state->rt = rt;
    state->mid = mid;
    state->send_counters = send_counters;
    state->flow_sent = (bool *)calloc((size_t)rt->ctx.num_reducer,
        sizeof(*(state->flow_sent)));
    if(state->flow_sent == NULL) {
        return -1;
    }

    if(rt->ctx.config.mode == TOP_MODE_SORT) {
        state->sorter = sorter_array_init(rt->ctx.num_reducer);
        return (state->sorter != NULL) ? 0 : -1;
    }

    if(rt->ctx.config.mode == TOP_MODE_FILTER || top_query_mode(rt->ctx.config.mode)) return 0;

    cfg = rt->ctx.config.host_mapper_aggr_config;
    normalize_mapper_aggr_config(rt, &cfg);
    state->aggregator = aggregator_array_init(&cfg);
    return (state->aggregator != NULL) ? 0 : -1;
}

static void
mapper_compute_destroy(mapper_compute_state_t *state)
{
    if(state == NULL) {
        return;
    }

    aggregator_array_destroy(&(state->aggregator));
    sorter_array_destroy(&(state->sorter));
    free(state->flow_sent);
    memset(state, 0, sizeof(*state));
}

static int
mapper_compute_consume_block(mapper_compute_state_t *state,
    struct block_metadata_t *block_meta)
{
    runtime_t *rt;
    kv_pair_t *pairs;
    int leftover;
    int compute_count;

    if(state == NULL || block_meta == NULL) {
        return -1;
    }

    rt = state->rt;
    if(rt == NULL) {
        return -1;
    }

    pairs = (kv_pair_t *)(block_meta + 1);
    if(rt->ctx.config.mode == TOP_MODE_SORT) {
        compute_count = (int)(rt->ctx.config.host_mapper_computation_ratio *
            (double)block_meta->num_kv);
        if(compute_count < 0) {
            compute_count = 0;
        }
        if(compute_count > block_meta->num_kv) {
            compute_count = block_meta->num_kv;
        }

        if(compute_count > 0 &&
            sorter_array_insert(state->sorter, block_meta->rid, pairs,
                (size_t)compute_count) != 0) {
            return -1;
        }

        leftover = block_meta->num_kv - compute_count;
        if(leftover <= 0) {
            free(block_meta);
            return 0;
        }

        memmove(pairs, pairs + compute_count, (size_t)leftover * sizeof(*pairs));
        block_meta->num_kv = leftover;
        block_meta->size = (size_t)leftover * sizeof(*pairs);
        assign_send_bid(block_meta, &(state->send_counters[block_meta->rid]),
            false);
        int rid = block_meta->rid;
        if(transport_send_block(rt, block_meta) < 0) return -1;
        state->flow_sent[rid] = true;
        return 0;
    }

    if(top_query_mode(rt->ctx.config.mode)) {
        size_t remaining;
        size_t selected = (size_t)(rt->ctx.config.host_mapper_computation_ratio * block_meta->num_kv);
        if(top_query_prefix(rt->ctx.config.mode, &rt->ctx.config.query, &rt->ctx.build,
            pairs, block_meta->num_kv, selected, &remaining)) { free(block_meta); return -1; }
        leftover = (int)remaining;
    } else if(rt->ctx.config.mode == TOP_MODE_FILTER) {
        size_t selected = (size_t)(rt->ctx.config.host_mapper_computation_ratio *
            (double)block_meta->num_kv);
        top_filter_result_t result = top_filter_prefix(&rt->ctx.config.filter,
            pairs, (size_t)block_meta->num_kv, selected);
        leftover = (int)(result.survivors + result.untouched);
    } else {
        leftover = aggregator_array_insert(state->aggregator, 0, block_meta->rid,
            pairs, block_meta->num_kv,
            rt->ctx.config.host_mapper_computation_ratio);
    }
    if(leftover < 0) {
        return -1;
    }
    if(leftover == 0) {
        free(block_meta);
        return 0;
    }

    block_meta->num_kv = leftover;
    block_meta->size = (size_t)leftover * sizeof(*pairs);
    assign_send_bid(block_meta, &(state->send_counters[block_meta->rid]), false);
    int rid = block_meta->rid;
    if(transport_send_block(rt, block_meta) < 0) return -1;
    state->flow_sent[rid] = true;
    return 0;
}

static int
mapper_compute_finalize(mapper_compute_state_t *state)
{
    runtime_t *rt;
    kv_pair_t *tmp_buf;

    if(state == NULL || state->rt == NULL) {
        return -1;
    }

    rt = state->rt;
    if(rt->ctx.config.mode == TOP_MODE_FILTER || top_query_mode(rt->ctx.config.mode)) {
        for(int rid = 0; rid < rt->ctx.num_reducer; ++rid)
            if(send_pairs_as_blocks(rt, state->mid, rid, state->send_counters,
                NULL, 0, true, &state->flow_sent[rid]) < 0) return -1;
        return 0;
    }
    if(rt->ctx.config.mode == TOP_MODE_SORT) {
        for(int rid = 0; rid < rt->ctx.num_reducer; ++rid) {
            kv_pair_t *sorted;
            size_t sorted_count;

            sorted = sorter_array_dump(state->sorter, rid, &sorted_count);
            if(sorted_count > 0 && sorted == NULL) {
                return -1;
            }
            if(send_pairs_as_blocks(rt, state->mid, rid, state->send_counters,
                sorted, sorted_count, true, &(state->flow_sent[rid])) < 0) {
                free(sorted);
                return -1;
            }
            free(sorted);
        }
        return 0;
    }

    tmp_buf = (kv_pair_t *)malloc((size_t)rt->ctx.max_kv_per_block *
        sizeof(*tmp_buf));
    if(tmp_buf == NULL) {
        return -1;
    }

    for(int rid = 0; rid < rt->ctx.num_reducer; ++rid) {
        bool closed;
        int dumped;

        closed = false;
        for(;;) {
            bool is_last;

            dumped = aggregator_array_dump(state->aggregator, 0, rid, tmp_buf,
                (int)rt->ctx.max_kv_per_block);
            if(dumped <= 0) {
                break;
            }

            is_last = aggregator_array_is_empty(state->aggregator, 0, rid) != 0;
            if(send_pairs_as_blocks(rt, state->mid, rid, state->send_counters,
                tmp_buf, (size_t)dumped, is_last, &(state->flow_sent[rid])) < 0) {
                free(tmp_buf);
                return -1;
            }
            if(is_last) {
                closed = true;
            }
        }

        if(!closed) {
            struct block_metadata_t *empty_block = make_empty_fin_block(rt,
                state->mid, rid, state->send_counters);
            if(empty_block == NULL || transport_send_block(rt, empty_block) < 0) {
                free(empty_block);
                free(tmp_buf);
                return -1;
            }
            state->flow_sent[rid] = true;
        }
    }

    free(tmp_buf);
    return 0;
}

static int
send_all(int fd, const void *buf, size_t len)
{
    const char *p;
    ssize_t sent;

    p = (const char *)buf;
    while(len > 0) {
        sent = send(fd, p, len, 0);
        if(sent < 0) {
            if(errno == EINTR) {
                continue;
            }
            return -1;
        }
        if(sent == 0) {
            return -1;
        }
        p += (size_t)sent;
        len -= (size_t)sent;
    }

    return 0;
}

static int
recv_all(int fd, void *buf, size_t len)
{
    char *p;
    ssize_t got;

    p = (char *)buf;
    while(len > 0) {
        got = recv(fd, p, len, 0);
        if(got < 0) {
            if(errno == EINTR) {
                continue;
            }
            return -1;
        }
        if(got == 0) {
            return 1;
        }
        p += (size_t)got;
        len -= (size_t)got;
    }

    return 0;
}

static int
tcp_exchange_hello(int fd, int local_node_id, int *peer_node_id)
{
    uint32_t local_id;
    uint32_t remote_id;

    local_id = htonl((uint32_t)local_node_id);
    if(send_all(fd, &local_id, sizeof(local_id)) < 0) {
        return -1;
    }
    if(recv_all(fd, &remote_id, sizeof(remote_id)) != 0) {
        return -1;
    }

    if(peer_node_id != NULL) {
        *peer_node_id = (int)ntohl(remote_id);
    }
    return 0;
}

static tcp_peer_conn_t *
tcp_find_peer(tcp_transport_t *transport, int node_id)
{
    if(transport == NULL) {
        return NULL;
    }

    for(size_t i = 0; i < transport->num_peers; ++i) {
        if(transport->peers[i].node_id == node_id) {
            return &(transport->peers[i]);
        }
    }

    return NULL;
}

static int
tcp_send_remote_block(runtime_t *rt, struct block_metadata_t *block_meta)
{
    tcp_transport_t *transport;
    const topology_node_t *node;
    tcp_peer_conn_t *peer;
    uint32_t wire_size;
    size_t total_size;
    int ret;

    transport = &(rt->tcp);
    node = topology_route_reducer(rt->ctx.topology, block_meta->rid);
    if(node == NULL) {
        return -1;
    }

    peer = tcp_find_peer(transport, node->node_id);
    if(peer == NULL) {
        return -1;
    }

    total_size = block_total_size(block_meta);
    if(total_size > UINT32_MAX) {
        return -1;
    }
    wire_size = htonl((uint32_t)total_size);

    pthread_mutex_lock(&(peer->send_mutex));
    ret = send_all(peer->fd, &wire_size, sizeof(wire_size));
    if(ret == 0) {
        ret = send_all(peer->fd, block_meta, total_size);
    }
    pthread_mutex_unlock(&(peer->send_mutex));

    free(block_meta);
    return ret;
}

static void *
tcp_recv_thread_main(void *arg)
{
    tcp_peer_conn_t *peer;
    runtime_t *rt;
    uint32_t wire_size;
    size_t total_size;
    struct block_metadata_t *block_meta;
    int ret;

    peer = (tcp_peer_conn_t *)arg;
    rt = peer->rt;
    if(rt == NULL) {
        return NULL;
    }

    while(!rt->tcp.stop && !rt->ctx.force_quit) {
        ret = recv_all(peer->fd, &wire_size, sizeof(wire_size));
        if(ret != 0) {
            break;
        }

        total_size = (size_t)ntohl(wire_size);
        if(total_size < sizeof(struct block_metadata_t) ||
            total_size > rt->ctx.config.block_size) {
            break;
        }

        block_meta = (struct block_metadata_t *)malloc(
            (size_t)rt->ctx.config.block_size);
        if(block_meta == NULL) {
            break;
        }
        memset(block_meta, 0, (size_t)rt->ctx.config.block_size);
        ret = recv_all(peer->fd, block_meta, total_size);
        if(ret != 0) {
            free(block_meta);
            break;
        }

        if(dispatch_block_to_worker(rt, block_meta) < 0) {
            free(block_meta);
            break;
        }
    }

    return NULL;
}

static int
tcp_listener_open(const topology_node_t *local_node)
{
    int fd;
    int opt;
    struct sockaddr_in addr;

    if(local_node == NULL) {
        return -1;
    }

    fd = socket(AF_INET, SOCK_STREAM, 0);
    if(fd < 0) {
        return -1;
    }

    opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(local_node->host_port);
    if(inet_pton(AF_INET, local_node->host_ip, &(addr.sin_addr)) != 1) {
        close(fd);
        return -1;
    }

    if(bind(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0 ||
        listen(fd, 64) != 0) {
        close(fd);
        return -1;
    }

    return fd;
}

static int
tcp_connect_to_node(const topology_node_t *node)
{
    int fd;
    struct sockaddr_in addr;

    if(node == NULL) {
        return -1;
    }

    fd = socket(AF_INET, SOCK_STREAM, 0);
    if(fd < 0) {
        return -1;
    }

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(node->host_port);
    if(inet_pton(AF_INET, node->host_ip, &(addr.sin_addr)) != 1) {
        close(fd);
        return -1;
    }

    while(connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        if(errno == EINTR) {
            continue;
        }
        if(errno != ECONNREFUSED && errno != ETIMEDOUT &&
            errno != EHOSTUNREACH && errno != ENETUNREACH) {
            close(fd);
            return -1;
        }
        sleep_brief();
    }

    return fd;
}

static int
tcp_transport_init(runtime_t *rt)
{
    tcp_transport_t *transport;
    const topology_node_t *local_node;
    size_t remote_count;
    size_t accepted;
    int local_node_id;

    if(rt == NULL) {
        return -1;
    }

    transport = &(rt->tcp);
    memset(transport, 0, sizeof(*transport));
    transport->rt = rt;
    transport->listener_fd = -1;

    if(rt->ctx.topology->num_nodes <= 1) {
        transport->initialized = true;
        return 0;
    }

    local_node = topology_get_local_node(rt->ctx.topology);
    if(local_node == NULL) {
        return -1;
    }

    local_node_id = local_node->node_id;
    remote_count = rt->ctx.topology->num_nodes - 1;
    transport->peers = (tcp_peer_conn_t *)calloc(remote_count,
        sizeof(*(transport->peers)));
    if(transport->peers == NULL) {
        return -1;
    }

    transport->listener_fd = tcp_listener_open(local_node);
    if(transport->listener_fd < 0) {
        return -1;
    }

    transport->num_peers = 0;
    for(size_t i = 0; i < rt->ctx.topology->num_nodes; ++i) {
        const topology_node_t *node = &(rt->ctx.topology->nodes[i]);
        int fd;
        int peer_id;

        if(node->node_id >= local_node_id) {
            continue;
        }

        fd = tcp_connect_to_node(node);
        if(fd < 0) {
            return -1;
        }
        if(tcp_exchange_hello(fd, local_node_id, &peer_id) < 0 ||
            peer_id != node->node_id) {
            close(fd);
            return -1;
        }

        transport->peers[transport->num_peers].node_id = peer_id;
        transport->peers[transport->num_peers].rt = rt;
        transport->peers[transport->num_peers].fd = fd;
        pthread_mutex_init(&(transport->peers[transport->num_peers].send_mutex),
            NULL);
        ++transport->num_peers;
    }

    accepted = transport->num_peers;
    while(accepted < remote_count) {
        int fd;
        int peer_id;
        struct sockaddr_in addr;
        socklen_t addrlen;

        addrlen = sizeof(addr);
        fd = accept(transport->listener_fd, (struct sockaddr *)&addr, &addrlen);
        if(fd < 0) {
            if(errno == EINTR) {
                continue;
            }
            return -1;
        }

        if(tcp_exchange_hello(fd, local_node_id, &peer_id) < 0) {
            close(fd);
            return -1;
        }

        transport->peers[transport->num_peers].node_id = peer_id;
        transport->peers[transport->num_peers].rt = rt;
        transport->peers[transport->num_peers].fd = fd;
        pthread_mutex_init(&(transport->peers[transport->num_peers].send_mutex),
            NULL);
        ++transport->num_peers;
        ++accepted;
    }

    for(size_t i = 0; i < transport->num_peers; ++i) {
        if(pthread_create(&(transport->peers[i].recv_thread), NULL,
            tcp_recv_thread_main, &(transport->peers[i])) != 0) {
            return -1;
        }
        transport->peers[i].recv_thread_started = true;
    }

    transport->initialized = true;
    return 0;
}

static void
tcp_transport_destroy(runtime_t *rt)
{
    tcp_transport_t *transport;

    if(rt == NULL) {
        return;
    }

    transport = &(rt->tcp);
    transport->stop = true;

    if(transport->listener_fd >= 0) {
        close(transport->listener_fd);
        transport->listener_fd = -1;
    }

    for(size_t i = 0; i < transport->num_peers; ++i) {
        if(transport->peers[i].fd >= 0) {
            shutdown(transport->peers[i].fd, SHUT_RDWR);
            close(transport->peers[i].fd);
            transport->peers[i].fd = -1;
        }
    }

    for(size_t i = 0; i < transport->num_peers; ++i) {
        if(transport->peers[i].recv_thread_started) {
            pthread_join(transport->peers[i].recv_thread, NULL);
        }
        pthread_mutex_destroy(&(transport->peers[i].send_mutex));
    }

    free(transport->peers);
    memset(transport, 0, sizeof(*transport));
    transport->listener_fd = -1;
}

#if TOP_HOST_WITH_DOCA
static void *
alloc_shared_region(size_t size)
{
    void *addr;

    addr = mmap(NULL, size, PROT_READ | PROT_WRITE,
        MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if(addr == MAP_FAILED) {
        return NULL;
    }

    memset(addr, 0, size);
    return addr;
}

static void
free_shared_region(void *addr, size_t size)
{
    if(addr != NULL) {
        munmap(addr, size);
    }
}

static int
dpu_progress_send(cc_state_t *cc_state, struct doca_comch_connection **peer)
{
    char recv_buf[CC_MAX_MSG_SIZE];
    size_t recv_len;
    doca_error_t result;

    recv_len = sizeof(recv_buf);
    result = cc_recv_msg(cc_state, recv_buf, &recv_len, peer);
    if(result == DOCA_SUCCESS || result == DOCA_ERROR_AGAIN) {
        return 0;
    }
    return -1;
}

static int
dpu_send_startup_msg(runtime_t *rt, const void *msg, size_t len)
{
    char send_buf[CC_MAX_MSG_SIZE];
    doca_error_t result;

    if(rt == NULL || msg == NULL || len > sizeof(send_buf)) {
        return -1;
    }

    memcpy(send_buf, msg, len);
    for(;;) {
        result = cc_send_msg(&(rt->ctx.cc_state), send_buf, len,
            &(rt->ctx.cc_peer), (union doca_data){.u64 = 0});
        if(result == DOCA_SUCCESS) {
            break;
        }
        if(result != DOCA_ERROR_AGAIN) {
            return -1;
        }
        if(dpu_progress_send(&(rt->ctx.cc_state), &(rt->ctx.cc_peer)) < 0) {
            return -1;
        }
    }

    while(__atomic_load_n(&(rt->ctx.cc_state.inflight_sends),
        __ATOMIC_SEQ_CST) != 0) {
        if(dpu_progress_send(&(rt->ctx.cc_state), &(rt->ctx.cc_peer)) < 0) {
            return -1;
        }
    }

    return 0;
}

static int
dpu_send_mmap_export(runtime_t *rt, int region, struct doca_mmap *mmap)
{
    const void *export_desc;
    size_t export_len;
    struct msg_mmap_export_t *msg;
    size_t msg_len;
    uint8_t send_buf[CC_MAX_MSG_SIZE];
    doca_error_t result;

    result = doca_mmap_export_pci(mmap, rt->ctx.dma_state.dev,
        &export_desc, &export_len);
    if(result != DOCA_SUCCESS) {
        return -1;
    }

    msg_len = offsetof(struct msg_mmap_export_t, payload) + export_len;
    if(msg_len > sizeof(send_buf)) {
        return -1;
    }

    msg = (struct msg_mmap_export_t *)send_buf;
    msg->type = MSG_TYPE_MMAP_EXPORT;
    msg->region = region;
    msg->payload_len = (uint32_t)export_len;
    memcpy(msg->payload, export_desc, export_len);
    return dpu_send_startup_msg(rt, send_buf, msg_len);
}

static int
dpu_queue_write(runtime_t *rt, void *addr, size_t size)
{
    dpu_write_req_t *req;

    req = (dpu_write_req_t *)calloc(1, sizeof(*req));
    if(req == NULL) {
        return -1;
    }

    req->addr = addr;
    req->size = size;
    pthread_mutex_lock(&(rt->dpu.mutex));
    if(rt->dpu.write_tail != NULL) {
        rt->dpu.write_tail->next = req;
    } else {
        rt->dpu.write_head = req;
    }
    rt->dpu.write_tail = req;
    pthread_cond_signal(&(rt->dpu.cond));
    pthread_mutex_unlock(&(rt->dpu.mutex));
    return 0;
}

static int
dpu_queue_free_addr(runtime_t *rt, void *addr)
{
    dpu_free_req_t *req;

    req = (dpu_free_req_t *)calloc(1, sizeof(*req));
    if(req == NULL) {
        return -1;
    }

    req->addr = addr;
    pthread_mutex_lock(&(rt->dpu.mutex));
    if(rt->dpu.free_tail != NULL) {
        rt->dpu.free_tail->next = req;
    } else {
        rt->dpu.free_head = req;
    }
    rt->dpu.free_tail = req;
    pthread_cond_signal(&(rt->dpu.cond));
    pthread_mutex_unlock(&(rt->dpu.mutex));
    return 0;
}

static int
dpu_send_write_block(runtime_t *rt, struct block_metadata_t *block_meta)
{
    void *slot;
    size_t total_size;
    int rc;

    total_size = block_total_size(block_meta);
    if(total_size > rt->ctx.config.block_size) {
        free(block_meta);
        return -1;
    }

    slot = mempool_alloc(rt->ctx.host_write_pool);
    while(slot == NULL && !rt->ctx.force_quit) {
        sleep_brief();
        slot = mempool_alloc(rt->ctx.host_write_pool);
    }
    if(slot == NULL) {
        free(block_meta);
        return -1;
    }

    memcpy(slot, block_meta, total_size);
    free(block_meta);
    rc = dpu_queue_write(rt, slot, total_size);
    if(rc == 0) {
        analysis_log_block_event(rt, "host_to_dpu_send",
            (const struct block_metadata_t *)slot);
    }
    return rc;
}

static int
dpu_thread_try_send_write(runtime_t *rt, char *send_buf, size_t *len_out)
{
    struct msg_write_t *msg_write;
    struct write_task_t *tasks;
    dpu_write_req_t *req;
    int max_task;
    int num_task;

    pthread_mutex_lock(&(rt->dpu.mutex));
    if(rt->dpu.write_head == NULL) {
        pthread_mutex_unlock(&(rt->dpu.mutex));
        return 0;
    }

    msg_write = (struct msg_write_t *)send_buf;
    tasks = (struct write_task_t *)(msg_write + 1);
    max_task = (CC_MAX_MSG_SIZE - (int)sizeof(*msg_write)) /
        (int)sizeof(*tasks);
    num_task = 0;
    while(rt->dpu.write_head != NULL && num_task < max_task) {
        req = rt->dpu.write_head;
        rt->dpu.write_head = req->next;
        if(rt->dpu.write_head == NULL) {
            rt->dpu.write_tail = NULL;
        }

        tasks[num_task].addr = req->addr;
        tasks[num_task].size = req->size;
        ++num_task;
        free(req);
    }
    pthread_mutex_unlock(&(rt->dpu.mutex));

    msg_write->type = MSG_TYPE_WRITE;
    msg_write->num_task = num_task;
    *len_out = sizeof(*msg_write) + (size_t)num_task * sizeof(*tasks);
    return (num_task > 0);
}

static int
dpu_thread_try_send_free(runtime_t *rt, char *send_buf, size_t *len_out)
{
    struct msg_free_t *msg_free;
    void **addrs;
    dpu_free_req_t *req;
    int max_addr;
    int addr_num;

    pthread_mutex_lock(&(rt->dpu.mutex));
    if(rt->dpu.free_head == NULL) {
        pthread_mutex_unlock(&(rt->dpu.mutex));
        return 0;
    }

    msg_free = (struct msg_free_t *)send_buf;
    addrs = (void **)(msg_free + 1);
    max_addr = (CC_MAX_MSG_SIZE - (int)sizeof(*msg_free)) /
        (int)sizeof(void *);
    addr_num = 0;
    while(rt->dpu.free_head != NULL && addr_num < max_addr) {
        req = rt->dpu.free_head;
        rt->dpu.free_head = req->next;
        if(rt->dpu.free_head == NULL) {
            rt->dpu.free_tail = NULL;
        }

        addrs[addr_num++] = req->addr;
        free(req);
    }
    pthread_mutex_unlock(&(rt->dpu.mutex));

    msg_free->type = MSG_TYPE_FREE;
    msg_free->addr_num = addr_num;
    *len_out = sizeof(*msg_free) + (size_t)addr_num * sizeof(void *);
    return (addr_num > 0);
}

static int
dpu_handle_wait_batch(runtime_t *rt, const struct msg_wait_batch_t *batch,
    size_t msg_len)
{
    const struct msg_wait_t *waits;
    size_t required_len;

    if(batch == NULL || batch->num_task < 0) {
        return -1;
    }

    required_len = sizeof(*batch) +
        (size_t)batch->num_task * sizeof(struct msg_wait_t);
    if(msg_len < required_len) {
        return -1;
    }

    waits = (const struct msg_wait_t *)(batch + 1);
    for(int i = 0; i < batch->num_task; ++i) {
        struct block_metadata_t *block_meta;

        if(waits[i].size < sizeof(struct block_metadata_t) ||
            waits[i].size > rt->ctx.config.block_size) {
            return -1;
        }

        block_meta = (struct block_metadata_t *)malloc(
            (size_t)rt->ctx.config.block_size);
        if(block_meta == NULL) {
            return -1;
        }
        memset(block_meta, 0, (size_t)rt->ctx.config.block_size);
        memcpy(block_meta, waits[i].addr, waits[i].size);
        top_statistics_record_dpu_to_host_block(&(rt->stats), block_meta->rid,
            waits[i].size);
        analysis_log_block_event(rt, "dpu_to_host_arrive", block_meta);

        if(dpu_queue_free_addr(rt, waits[i].addr) < 0 ||
            dispatch_block_to_worker(rt, block_meta) < 0) {
            free(block_meta);
            return -1;
        }
    }

    return 0;
}

static int
dpu_handle_free_msg(runtime_t *rt, const struct msg_free_t *msg_free,
    size_t msg_len)
{
    void **addrs;
    size_t required_len;

    if(msg_free == NULL || msg_free->addr_num < 0) {
        return -1;
    }

    required_len = sizeof(*msg_free) +
        (size_t)msg_free->addr_num * sizeof(void *);
    if(msg_len < required_len) {
        return -1;
    }

    addrs = (void **)(msg_free + 1);
    for(int i = 0; i < msg_free->addr_num; ++i) {
        mempool_free(rt->ctx.host_write_pool, addrs[i]);
    }

    return 0;
}

static int
dpu_handle_runtime_msg(runtime_t *rt, void *buf, size_t msg_len)
{
    int type;

    if(buf == NULL || msg_len < sizeof(int)) {
        return -1;
    }

    type = *((int *)buf);
    switch(type) {
    case MSG_TYPE_WAIT_BATCH:
        return dpu_handle_wait_batch(rt, (const struct msg_wait_batch_t *)buf,
            msg_len);
    case MSG_TYPE_FREE:
        return dpu_handle_free_msg(rt, (const struct msg_free_t *)buf,
            msg_len);
    default:
        return -1;
    }
}

static bool
dpu_expected_disconnect(runtime_t *rt, doca_error_t error)
{
    return __atomic_load_n(&rt->workload_done, __ATOMIC_ACQUIRE) &&
        (error == DOCA_ERROR_CONNECTION_RESET || error == DOCA_ERROR_CONNECTION_ABORTED ||
         error == DOCA_ERROR_NOT_CONNECTED);
}

static void *
dpu_transport_thread_main(void *arg)
{
    runtime_t *rt;
    char send_buf[CC_MAX_MSG_SIZE];
    char recv_buf[CC_MAX_MSG_SIZE];
    size_t send_len;
    size_t recv_len;
    doca_error_t result;
    int did_work;

    rt = (runtime_t *)arg;
    while(!rt->dpu.stop || rt->dpu.write_head != NULL || rt->dpu.free_head != NULL ||
        __atomic_load_n(&(rt->ctx.cc_state.inflight_sends), __ATOMIC_SEQ_CST) != 0) {
        did_work = 0;

        if(__atomic_load_n(&(rt->ctx.cc_state.inflight_sends),
            __ATOMIC_SEQ_CST) == 0) {
            if(dpu_thread_try_send_write(rt, send_buf, &send_len) > 0 ||
                dpu_thread_try_send_free(rt, send_buf, &send_len) > 0) {
                result = cc_send_msg(&(rt->ctx.cc_state), send_buf, send_len,
                    &(rt->ctx.cc_peer), (union doca_data){.u64 = 0});
                if(result == DOCA_SUCCESS) {
                    did_work = 1;
                } else if(result != DOCA_ERROR_AGAIN) {
                    if(!dpu_expected_disconnect(rt, result)) rt->ctx.force_quit = 1;
                    break;
                }
            }
        }

        recv_len = sizeof(recv_buf);
        result = cc_recv_msg(&(rt->ctx.cc_state), recv_buf, &recv_len,
            &(rt->ctx.cc_peer));
        if(result == DOCA_SUCCESS) {
            if(dpu_handle_runtime_msg(rt, recv_buf, recv_len) < 0) {
                rt->ctx.force_quit = 1;
                break;
            }
            did_work = 1;
        } else if(result != DOCA_ERROR_AGAIN) {
            if(!rt->dpu.stop && !dpu_expected_disconnect(rt, result)) {
                rt->ctx.force_quit = 1;
            }
            break;
        }

        if(!did_work) {
            pthread_mutex_lock(&(rt->dpu.mutex));
            if(!rt->dpu.stop && rt->dpu.write_head == NULL &&
                rt->dpu.free_head == NULL &&
                __atomic_load_n(&(rt->ctx.cc_state.inflight_sends),
                    __ATOMIC_SEQ_CST) == 0) {
                struct timespec wake_ts;

                if(clock_gettime(CLOCK_MONOTONIC, &wake_ts) == 0) {
                    timespec_add_ns(&wake_ts, 1000000L);
                    (void)pthread_cond_timedwait(&(rt->dpu.cond),
                        &(rt->dpu.mutex), &wake_ts);
                }
            }
            pthread_mutex_unlock(&(rt->dpu.mutex));
        }
    }

    return NULL;
}

static int
dpu_transport_init(runtime_t *rt)
{
    const topology_node_t *local_node;
    struct msg_init_t msg_init;
    struct doca_dev *cc_dev;
    doca_error_t result;
    char *server_name;

    if(rt == NULL) {
        return -1;
    }

    memset(&(rt->dpu), 0, sizeof(rt->dpu));
    rt->dpu.rt = rt;

    if(pthread_mutex_init(&(rt->dpu.mutex), NULL) != 0) {
        return -1;
    }
    rt->dpu.mutex_initialized = true;
    if(pthread_cond_init(&(rt->dpu.cond), NULL) != 0) {
        pthread_mutex_destroy(&(rt->dpu.mutex));
        rt->dpu.mutex_initialized = false;
        return -1;
    }
    rt->dpu.cond_initialized = true;

    local_node = topology_get_local_node(rt->ctx.topology);
    if(local_node == NULL) {
        return -1;
    }
    cc_dev = NULL;

    result = dma_init(&(rt->ctx.dma_state));
    if(result != DOCA_SUCCESS) {
        return -1;
    }
    result = dma_open_device(&(rt->ctx.dma_state), rt->ctx.config.dma.dev_pci_addr);
    if(result != DOCA_SUCCESS) {
        return -1;
    }

    rt->ctx.host_write_buf = alloc_shared_region(HOST_WRITE_MMAP_SIZE);
    rt->ctx.host_read_buf = alloc_shared_region(HOST_READ_MMAP_SIZE);
    if(rt->ctx.host_write_buf == NULL || rt->ctx.host_read_buf == NULL) {
        return -1;
    }
    if(rt->ctx.config.enable_spill_back) {
        rt->ctx.host_spill_buf = alloc_shared_region(HOST_SPILL_MMAP_SIZE);
        if(rt->ctx.host_spill_buf == NULL) {
            return -1;
        }
    }

    result = core_mmap_create_by_addr(rt->ctx.host_write_buf, HOST_WRITE_MMAP_SIZE,
        rt->ctx.dma_state.dev,
        DOCA_ACCESS_FLAG_LOCAL_READ_WRITE | DOCA_ACCESS_FLAG_PCI_READ_WRITE,
        &(rt->ctx.host_write_mmap));
    if(result != DOCA_SUCCESS) {
        return -1;
    }
    result = core_mmap_create_by_addr(rt->ctx.host_read_buf, HOST_READ_MMAP_SIZE,
        rt->ctx.dma_state.dev,
        DOCA_ACCESS_FLAG_LOCAL_READ_WRITE | DOCA_ACCESS_FLAG_PCI_READ_WRITE,
        &(rt->ctx.host_read_mmap));
    if(result != DOCA_SUCCESS) {
        return -1;
    }
    if(rt->ctx.config.enable_spill_back) {
        result = core_mmap_create_by_addr(rt->ctx.host_spill_buf,
            HOST_SPILL_MMAP_SIZE, rt->ctx.dma_state.dev,
            DOCA_ACCESS_FLAG_LOCAL_READ_WRITE | DOCA_ACCESS_FLAG_PCI_READ_WRITE,
            &(rt->ctx.host_spill_mmap));
        if(result != DOCA_SUCCESS) {
            return -1;
        }
    }

    rt->ctx.host_write_pool = mempool_create_by_addr(rt->ctx.host_write_buf,
        HOST_WRITE_MMAP_SIZE, (size_t)rt->ctx.config.block_size);
    if(rt->ctx.host_write_pool == NULL) {
        return -1;
    }

    server_name = dup_string_or_default(rt->ctx.config.comch.server_name,
        CC_DEFAULT_SERVER_NAME);
    if(server_name == NULL) {
        return -1;
    }
    free((void *)rt->ctx.config.comch.server_name);
    rt->ctx.config.comch.server_name = server_name;

    result = cc_init(&(rt->ctx.cc_state), &cc_dev,
        rt->ctx.config.comch.dev_pci_addr, rt->ctx.config.comch.server_name);
    if(result != DOCA_SUCCESS) {
        return -1;
    }
    result = cc_client_connect(&(rt->ctx.cc_state), &(rt->ctx.cc_peer));
    if(result != DOCA_SUCCESS) {
        return -1;
    }

    memset(&msg_init, 0, sizeof(msg_init));
    msg_init.type = MSG_TYPE_INIT;
    msg_init.eid = rt->ctx.eid;
    msg_init.sid = rt->ctx.sid;
    msg_init.num_mapper = rt->ctx.num_mapper;
    msg_init.num_reducer = rt->ctx.num_reducer;
    /* The DPU checks this against its own: both sides cut blocks to this size,
     * and a per-side --set override is now able to make them differ. */
    msg_init.block_size = rt->ctx.config.block_size;
    struct msg_init_filter_t filter_init = {0};
    struct msg_init_query_t query_init = {0};
    const void *init_payload = &msg_init;
    size_t init_size = sizeof(msg_init);
    if(rt->ctx.config.mode == TOP_MODE_FILTER) {
        filter_init.base = msg_init;
        filter_init.base.type = MSG_TYPE_INIT_FILTER;
        filter_init.version = 1;
        filter_init.field = rt->ctx.config.filter.field;
        filter_init.min = rt->ctx.config.filter.min;
        filter_init.max = rt->ctx.config.filter.max;
        init_payload = &filter_init;
        init_size = sizeof(filter_init);
    }
    if(top_query_mode(rt->ctx.config.mode)) {
        const top_query_config_t *cfg = &rt->ctx.config.query;
        query_init.base = msg_init; query_init.base.type = MSG_TYPE_INIT_QUERY;
        query_init.version = 1; query_init.mode = rt->ctx.config.mode;
        query_init.k = cfg->k; query_init.partial_pairs = cfg->partial_pairs;
        query_init.run_pairs = cfg->run_pairs; query_init.build_budget_bytes = cfg->build_budget_bytes;
        query_init.bloom_bytes = cfg->bloom_bytes; query_init.bloom_hashes = cfg->bloom_hashes;
        if(rt->ctx.config.mode == TOP_MODE_SEMIJOIN) memcpy(query_init.build_digest, cfg->build_digest, 65);
        init_payload = &query_init; init_size = sizeof(query_init);
    }
    if(dpu_send_startup_msg(rt, init_payload, init_size) < 0 ||
        dpu_send_mmap_export(rt, MSG_MMAP_REGION_WRITE,
            rt->ctx.host_write_mmap) < 0 ||
        dpu_send_mmap_export(rt, MSG_MMAP_REGION_READ,
            rt->ctx.host_read_mmap) < 0) {
        return -1;
    }
    if(rt->ctx.config.enable_spill_back &&
        dpu_send_mmap_export(rt, MSG_MMAP_REGION_SPILL,
            rt->ctx.host_spill_mmap) < 0) {
        return -1;
    }

    if(pthread_create(&(rt->dpu.thread), NULL, dpu_transport_thread_main,
        rt) != 0) {
        return -1;
    }
    rt->dpu.thread_started = true;
    rt->dpu.initialized = true;
    return 0;
}

static void
dpu_transport_destroy(runtime_t *rt)
{
    dpu_write_req_t *write_req;
    dpu_free_req_t *free_req;

    if(rt == NULL) {
        return;
    }

    rt->dpu.stop = true;
    if(rt->dpu.cond_initialized) {
        pthread_cond_broadcast(&(rt->dpu.cond));
    }
    if(rt->dpu.thread_started) {
        pthread_join(rt->dpu.thread, NULL);
    }

    while(rt->dpu.write_head != NULL) {
        write_req = rt->dpu.write_head;
        rt->dpu.write_head = write_req->next;
        mempool_free(rt->ctx.host_write_pool, write_req->addr);
        free(write_req);
    }
    while(rt->dpu.free_head != NULL) {
        free_req = rt->dpu.free_head;
        rt->dpu.free_head = free_req->next;
        free(free_req);
    }

    cc_destroy(&(rt->ctx.cc_state), rt->ctx.cc_peer);
    if(rt->ctx.host_write_mmap != NULL) {
        doca_mmap_destroy(rt->ctx.host_write_mmap);
        rt->ctx.host_write_mmap = NULL;
    }
    if(rt->ctx.host_read_mmap != NULL) {
        doca_mmap_destroy(rt->ctx.host_read_mmap);
        rt->ctx.host_read_mmap = NULL;
    }
    if(rt->ctx.host_spill_mmap != NULL) {
        doca_mmap_destroy(rt->ctx.host_spill_mmap);
        rt->ctx.host_spill_mmap = NULL;
    }
    mempool_destroy(rt->ctx.host_write_pool);
    rt->ctx.host_write_pool = NULL;
    free_shared_region(rt->ctx.host_write_buf, HOST_WRITE_MMAP_SIZE);
    free_shared_region(rt->ctx.host_read_buf, HOST_READ_MMAP_SIZE);
    if(rt->ctx.config.enable_spill_back) {
        free_shared_region(rt->ctx.host_spill_buf, HOST_SPILL_MMAP_SIZE);
    }
    rt->ctx.host_write_buf = NULL;
    rt->ctx.host_read_buf = NULL;
    rt->ctx.host_spill_buf = NULL;
    dma_destroy(&(rt->ctx.dma_state));

    if(rt->dpu.cond_initialized) {
        pthread_cond_destroy(&(rt->dpu.cond));
    }
    if(rt->dpu.mutex_initialized) {
        pthread_mutex_destroy(&(rt->dpu.mutex));
    }
    memset(&(rt->dpu), 0, sizeof(rt->dpu));
}
#else
static int
dpu_transport_init(runtime_t *rt)
{
    (void)rt;
    return -1;
}

static void
dpu_transport_destroy(runtime_t *rt)
{
    (void)rt;
}
#endif

static int
transport_send_block(runtime_t *rt, struct block_metadata_t *block_meta)
{
    const topology_node_t *reducer_node;
    uint64_t input_wait_ns;

    if(rt == NULL || block_meta == NULL) {
        return -1;
    }

    /* Pace the offered load before choosing a transport, not inside one.
     * While this sat in the DPU branch the TCP baseline ran unpaced, so the
     * baseline and the runs it was meant to be compared against were not
     * offered the same input rate, and the comparison measured that
     * difference as much as anything else. */
    input_wait_ns = host_pacer_acquire(rt, &rt->input_pacer,
        block_total_size(block_meta));
    if(input_wait_ns == UINT64_MAX) {
        free(block_meta);
        return -1;
    }
    top_statistics_record_input_block(&(rt->stats),
        block_total_size(block_meta), input_wait_ns);

#if TOP_HOST_WITH_DOCA
    if(rt->ctx.config.transport == TOP_TRANSPORT_DPU) {
        top_statistics_record_host_to_dpu_block(&(rt->stats), block_meta->mid,
            block_meta->rid, block_total_size(block_meta));
        return dpu_send_write_block(rt, block_meta);
    }
#else
    if(rt->ctx.config.transport == TOP_TRANSPORT_DPU) {
        free(block_meta);
        return -1;
    }
#endif

    reducer_node = topology_route_reducer(rt->ctx.topology, block_meta->rid);
    if(reducer_node == NULL) {
        free(block_meta);
        return -1;
    }

    if(reducer_node->node_id == rt->ctx.topology->local_node_id) {
        return dispatch_block_to_worker(rt, block_meta);
    }

    return tcp_send_remote_block(rt, block_meta);
}

static int
finalize_reducer(runtime_t *rt, int local_index)
{
    reducer_runtime_t *reducer;
    kv_pair_t *sorted;
    size_t sorted_count;
    kv_pair_t *dump_buf;
    int dumped;

    if(rt == NULL || local_index < 0 ||
        (size_t)local_index >= rt->ctx.num_local_reducer ||
        rt->ctx.reducer_completed[local_index]) {
        return 0;
    }

    reducer = &(rt->reducers[local_index]);
    if(rt->ctx.config.mode == TOP_MODE_TOPK) {
        size_t n = reducer->topk.count;
        kv_pair_t *pairs = n ? malloc(n * sizeof(*pairs)) : NULL;
        if(n && !pairs) return -1;
        top_topk_finish(&reducer->topk, pairs);
        reducer->buffer.pairs = pairs; reducer->buffer.count = n; reducer->buffer.capacity = n;
    }
    if(rt->ctx.config.mode == TOP_MODE_SKYLINE) {
        top_reducer_result_t *result = &rt->ctx.results[local_index];
        if(top_skyline_finish(&reducer->skyline, &result->stream, &result->count)) return -1;
        top_statistics_record_reducer_end(&rt->stats, reducer->global_rid, result->count * sizeof(kv_pair_t));
        __atomic_store_n(&rt->ctx.reducer_completed[local_index], true, __ATOMIC_RELEASE);
        return 1;
    }
    if(rt->ctx.config.mode == TOP_MODE_REDUCE ||
        rt->ctx.config.mode == TOP_MODE_DISTINCT) {
        dump_buf = (kv_pair_t *)malloc(
            (size_t)rt->ctx.max_kv_per_block * sizeof(*dump_buf));
        if(dump_buf == NULL) {
            return -1;
        }

        for(;;) {
            dumped = aggregator_array_dump(rt->ctx.final_aggregator, 0,
                local_index, dump_buf, (int)rt->ctx.max_kv_per_block);
            if(dumped <= 0) {
                break;
            }
            if(result_buffer_append(&(reducer->buffer), dump_buf,
                (size_t)dumped) < 0) {
                free(dump_buf);
                return -1;
            }
        }
        free(dump_buf);
    } else if(rt->ctx.config.mode == TOP_MODE_SORT) {
        sorted_count = 0;
        sorted = sorter_array_dump((sorter_array_t *)rt->ctx.final_sorter,
            local_index, &sorted_count);
        if(sorted_count > 0 && sorted == NULL) {
            return -1;
        }
        free(rt->ctx.results[local_index].pairs);
        rt->ctx.results[local_index].pairs = sorted;
        rt->ctx.results[local_index].count = sorted_count;
        rt->ctx.reducer_completed[local_index] = true;
        top_statistics_record_reducer_end(&(rt->stats), reducer->global_rid,
            sorted_count * sizeof(kv_pair_t));
        return 1;
    }

    rt->ctx.results[local_index].pairs = reducer->buffer.pairs;
    rt->ctx.results[local_index].count = reducer->buffer.count;
    reducer->buffer.pairs = NULL;
    reducer->buffer.count = 0;
    reducer->buffer.capacity = 0;
    rt->ctx.reducer_completed[local_index] = true;
    top_statistics_record_reducer_end(&(rt->stats), reducer->global_rid,
        rt->ctx.results[local_index].count * sizeof(kv_pair_t));
    return 1;
}

/* The mode-specific half of consuming one reducer block. */
static int
apply_reducer_block(runtime_t *rt, int local_index,
    struct block_metadata_t *block_meta, kv_pair_t *kv_arr)
{
    if(rt->ctx.config.mode == TOP_MODE_TOPK) {
        for(int i = 0; i < block_meta->num_kv; ++i) top_topk_insert(&rt->reducers[local_index].topk, kv_arr[i]);
        return 0;
    }
    if(rt->ctx.config.mode == TOP_MODE_SKYLINE)
        return top_skyline_insert(&rt->reducers[local_index].skyline, kv_arr, block_meta->num_kv);
    if(rt->ctx.config.mode == TOP_MODE_SEMIJOIN) {
        size_t remaining;
        if(top_query_prefix(TOP_MODE_SEMIJOIN, &rt->ctx.config.query, &rt->ctx.build,
            kv_arr, block_meta->num_kv, block_meta->num_kv, &remaining)) return -1;
        return result_buffer_append(&rt->reducers[local_index].buffer, kv_arr, remaining);
    }
    if(rt->ctx.config.mode == TOP_MODE_FILTER) {
        top_filter_result_t result = top_filter_prefix(&rt->ctx.config.filter,
            kv_arr, (size_t)block_meta->num_kv, (size_t)block_meta->num_kv);
        return result_buffer_append(&rt->reducers[local_index].buffer, kv_arr,
            result.survivors);
    }
    if(rt->ctx.config.mode == TOP_MODE_NONE ||
        rt->ctx.config.mode == TOP_MODE_BYPASS) {
        return result_buffer_append(&(rt->reducers[local_index].buffer), kv_arr,
            (size_t)block_meta->num_kv);
    }

    if(rt->ctx.config.mode == TOP_MODE_REDUCE ||
        rt->ctx.config.mode == TOP_MODE_DISTINCT) {
        int leftover = aggregator_array_insert(rt->ctx.final_aggregator, 0,
            local_index, kv_arr, block_meta->num_kv, 1.0);

        /* main() requires the host reducer to be hashmap_unlimited, so this
         * insert cannot run out of capacity.  A nonzero leftover would mean
         * records dropped from what is supposed to be the exact answer, so
         * fail rather than quietly return a short result. */
        return (leftover == 0) ? 0 : -1;
    }

    if((block_meta->flag & BLOCK_META_FLAG_BYPASS) != 0 ||
        rt->ctx.config.transport == TOP_TRANSPORT_TCP) {
        return sorter_array_insert((sorter_array_t *)rt->ctx.final_sorter,
            local_index, kv_arr, (size_t)block_meta->num_kv);
    }

    return sorter_array_insert_sorted((sorter_array_t *)rt->ctx.final_sorter,
        local_index, kv_arr, (size_t)block_meta->num_kv);
}

static int
process_reduce_block(runtime_t *rt, int local_index,
    struct block_metadata_t *block_meta)
{
    kv_pair_t *kv_arr;
    struct timespec active_start;
    struct timespec active_end;
    uint64_t wait_ns;
    uint64_t active_ns;
    int status;

    kv_arr = (kv_pair_t *)(block_meta + 1);
    if(block_meta->num_kv <= 0) {
        return 0;
    }

    /* Pace every mode, not just reduce and distinct.  A limiter is chosen to
     * model a particular host; applying it to some workloads and not others
     * would mean the modelled machine changed depending on what was run on
     * it, which is not a machine anyone could reason about. */
    wait_ns = host_reducer_pacer_acquire(rt, (uint64_t)block_meta->num_kv);
    if(wait_ns == UINT64_MAX) {
        return -1;
    }

    clock_gettime(CLOCK_MONOTONIC, &active_start);
    status = apply_reducer_block(rt, local_index, block_meta, kv_arr);
    clock_gettime(CLOCK_MONOTONIC, &active_end);

    active_ns = (uint64_t)(active_end.tv_sec - active_start.tv_sec) *
        UINT64_C(1000000000) +
        (uint64_t)(active_end.tv_nsec - active_start.tv_nsec);
    top_statistics_record_reducer_work(&rt->stats,
        (uint64_t)block_meta->num_kv, active_ns, wait_ns);
    return status;
}

static int
process_tcp_reducer_block(runtime_t *rt, struct block_metadata_t *block_meta)
{
    int local_index;
    int flow_done;
    int reducer_done;
    block_counter_recv_t *flow_counter;

    if(validate_block(rt, block_meta, 0) < 0) {
        return -1;
    }

    local_index = rt->ctx.reducer_local_index[block_meta->rid];
    if(local_index < 0) {
        return -1;
    }
    top_statistics_record_reducer_start(&(rt->stats), block_meta->rid);

    flow_counter = &(rt->ctx.tcp_recv_counters[
        (size_t)local_index * (size_t)rt->ctx.num_mapper + (size_t)block_meta->mid]);
    if(block_meta->flag & BLOCK_META_FLAG_FIN) {
        block_counter_recv_set(flow_counter, block_meta->bid);
    }

    if(process_reduce_block(rt, local_index, block_meta) < 0) {
        return -1;
    }

    flow_done = block_counter_recv_register(flow_counter);
    if(!flow_done) {
        return 0;
    }

    reducer_done = block_counter_recv_register(
        &(rt->ctx.tcp_scope_counters[local_index]));
    if(!reducer_done) {
        return 0;
    }

    return finalize_reducer(rt, local_index);
}

static int
process_dpu_reducer_block(runtime_t *rt, struct block_metadata_t *block_meta)
{
    int local_index;

    if(validate_block(rt, block_meta, 1) < 0) {
        return -1;
    }

    local_index = rt->ctx.reducer_local_index[block_meta->rid];
    if(local_index < 0) {
        return -1;
    }
    top_statistics_record_reducer_start(&(rt->stats), block_meta->rid);

    if(block_meta->flag & BLOCK_META_FLAG_FIN) {
        block_counter_recv_set(&(rt->ctx.dpu_recv_counters[local_index]),
            block_meta->bid);
    }

    if(process_reduce_block(rt, local_index, block_meta) < 0) {
        return -1;
    }

    if(!block_counter_recv_register(&(rt->ctx.dpu_recv_counters[local_index]))) {
        return 0;
    }

    return finalize_reducer(rt, local_index);
}

static int
run_mapper(runtime_t *rt, int mid)
{
    mapper_compute_state_t mapper_compute;
    block_counter_send_t *partition_counters;
    block_counter_send_t *send_counters;
    partitioner_t *partitioner;
    kv_pair_t *input_base;
    size_t input_count;
    bool *flushed;
    bool use_host_compute;
    struct block_metadata_t *block_meta;

    input_base = mapper_input_base(rt, mid, &input_count);
    if(input_base == NULL && input_count != 0) {
        return -1;
    }
    top_statistics_record_mapper_start(&(rt->stats), mid);

    memset(&mapper_compute, 0, sizeof(mapper_compute));
    partition_counters = (block_counter_send_t *)calloc(
        (size_t)rt->ctx.num_reducer, sizeof(*partition_counters));
    send_counters = (block_counter_send_t *)calloc(
        (size_t)rt->ctx.num_reducer, sizeof(*send_counters));
    flushed = (bool *)calloc((size_t)rt->ctx.num_reducer, sizeof(*flushed));
    if(partition_counters == NULL || send_counters == NULL || flushed == NULL) {
        free(partition_counters);
        free(send_counters);
        free(flushed);
        return -1;
    }

    use_host_compute = mapper_host_compute_enabled(rt);
    for(int rid = 0; rid < rt->ctx.num_reducer; ++rid) {
        block_counter_send_init(&(partition_counters[rid]));
        block_counter_send_init(&(send_counters[rid]));
    }

    if(use_host_compute &&
        mapper_compute_init(rt, mid, send_counters, &mapper_compute) < 0) {
        free(partition_counters);
        free(send_counters);
        free(flushed);
        return -1;
    }

    partitioner = partitioner_create(rt->ctx.sid, mid, rt->ctx.num_reducer,
        rt->ctx.config.block_size, rt->ctx.config.partitioner, partition_counters);
    if(partitioner == NULL) {
        mapper_compute_destroy(&mapper_compute);
        free(partition_counters);
        free(send_counters);
        free(flushed);
        return -1;
    }

    for(size_t i = 0; i < input_count; ++i) {
        block_meta = partitioner_insert(partitioner, &(input_base[i]));
        if(block_meta == NULL) {
            continue;
        }

        if(use_host_compute) {
            if(mapper_compute_consume_block(&mapper_compute, block_meta) < 0) {
                partitioner_destroy(&partitioner);
                mapper_compute_destroy(&mapper_compute);
                free(partition_counters);
                free(send_counters);
                free(flushed);
                return -1;
            }
        } else {
            assign_send_bid(block_meta, &(send_counters[block_meta->rid]), false);
            if(transport_send_block(rt, block_meta) < 0) {
                partitioner_destroy(&partitioner);
                mapper_compute_destroy(&mapper_compute);
                free(partition_counters);
                free(send_counters);
                free(flushed);
                return -1;
            }
        }
    }

    while((block_meta = partitioner_take_pending(partitioner)) != NULL) {
        if(use_host_compute) {
            if(mapper_compute_consume_block(&mapper_compute, block_meta) < 0) {
                partitioner_destroy(&partitioner);
                mapper_compute_destroy(&mapper_compute);
                free(partition_counters);
                free(send_counters);
                free(flushed);
                return -1;
            }
        } else {
            block_meta->flag |= BLOCK_META_FLAG_FIN;
            flushed[block_meta->rid] = true;
            assign_send_bid(block_meta, &(send_counters[block_meta->rid]), true);
            if(transport_send_block(rt, block_meta) < 0) {
                partitioner_destroy(&partitioner);
                mapper_compute_destroy(&mapper_compute);
                free(partition_counters);
                free(send_counters);
                free(flushed);
                return -1;
            }
        }
    }

    if(use_host_compute) {
        if(mapper_compute_finalize(&mapper_compute) < 0) {
            partitioner_destroy(&partitioner);
            mapper_compute_destroy(&mapper_compute);
            free(partition_counters);
            free(send_counters);
            free(flushed);
            return -1;
        }
    } else {
        for(int rid = 0; rid < rt->ctx.num_reducer; ++rid) {
            if(flushed[rid]) {
                continue;
            }

            block_meta = make_empty_fin_block(rt, mid, rid, send_counters);
            if(block_meta == NULL || transport_send_block(rt, block_meta) < 0) {
                free(block_meta);
                partitioner_destroy(&partitioner);
                mapper_compute_destroy(&mapper_compute);
                free(partition_counters);
                free(send_counters);
                free(flushed);
                return -1;
            }
        }
    }

    partitioner_destroy(&partitioner);
    mapper_compute_destroy(&mapper_compute);
    free(partition_counters);
    free(send_counters);
    free(flushed);
    top_statistics_record_mapper_end(&(rt->stats), mid);
    return 0;
}

static void *
worker_thread_main(void *arg)
{
    worker_runtime_t *worker;
    runtime_t *rt;
    struct block_metadata_t *block_meta;
    size_t reducers_remaining;
    int finished;

    worker = (worker_runtime_t *)arg;
    rt = worker->rt;

    (void)pin_thread_to_cpu(worker->plan->cpu_core);

    if(top_control_worker_start(&rt->control, &rt->ctx.force_quit) != 0) return NULL;
    top_statistics_record_shuffle_start(&rt->stats);

    for(size_t i = 0; i < worker->plan->num_mapper_ids && !rt->ctx.force_quit; ++i) {
        if(run_mapper(rt, worker->plan->mapper_ids[i]) < 0) {
            rt->ctx.force_quit = 1;
            break;
        }
    }

    reducers_remaining = worker->plan->num_reducer_ids;
    while(reducers_remaining > 0 && !rt->ctx.force_quit) {
        block_meta = block_queue_pop(&(rt->worker_queues[worker->plan->worker_id]),
            &(rt->ctx.force_quit));
        if(block_meta == NULL) {
            continue;
        }

        if(rt->ctx.config.transport == TOP_TRANSPORT_DPU) {
            finished = process_dpu_reducer_block(rt, block_meta);
        } else {
            finished = process_tcp_reducer_block(rt, block_meta);
        }

        free(block_meta);

        if(finished < 0) {
            rt->ctx.force_quit = 1;
            break;
        }
        if(finished > 0) {
            --reducers_remaining;
        }
    }

    top_control_worker_end(&rt->control);
    return NULL;
}

static int
normalize_config(top_ctx_t *ctx)
{
    char *output_dir;
    char *output_prefix;

    if(ctx == NULL) {
        return -1;
    }

    if(ctx->config.mode == TOP_MODE_SKYLINE) ctx->config.partitioner = TOP_PARTITIONER_CONSTANT;
    if(ctx->config.mode == TOP_MODE_SORT) {
        ctx->config.partitioner = TOP_PARTITIONER_RANGE;
    }
    if(ctx->config.input.distribution != TOP_INPUT_ZIPF) {
        ctx->config.input.distribution = TOP_INPUT_UNIFORM;
    }
    if(ctx->config.input.seed == 0) {
        ctx->config.input.seed = 1U;
    }
    if(ctx->config.input.zipf_skew <= 0.0) {
        ctx->config.input.zipf_skew = 1.1;
    }

    output_dir = dup_string_or_default(ctx->config.output.dir, "output");
    output_prefix = dup_string_or_default(ctx->config.output.prefix, "reducer");
    if(output_dir == NULL || output_prefix == NULL) {
        free(output_dir);
        free(output_prefix);
        return -1;
    }
    free((void *)ctx->config.output.dir);
    free((void *)ctx->config.output.prefix);
    ctx->config.output.dir = output_dir;
    ctx->config.output.prefix = output_prefix;

    if(ctx->config.mode == TOP_MODE_REDUCE &&
        ctx->config.host_reducer_aggr_config.reduce_fn == NULL) {
        ctx->config.host_reducer_aggr_config.reduce_fn = reduce_sum_default;
    }

    return 0;
}

static int
load_topology(top_ctx_t *ctx)
{
    const topology_node_t *local_node;
    char *comch_dev;
    char *dma_dev;
    const char *host_dpu_transport_pci;

    if(topology_load(&(ctx->topology), ctx->config.topology_path) < 0) {
        return -1;
    }

    local_node = topology_get_local_node(ctx->topology);
    if(local_node == NULL) {
        return -1;
    }

    ctx->eid = local_node->eid;
    ctx->sid = 0;
    ctx->num_mapper = (int)ctx->topology->num_mappers;
    ctx->num_reducer = (int)ctx->topology->num_reducers;

    if(ctx->config.transport != TOP_TRANSPORT_DPU) {
        return 0;
    }

    /*
     * In DPU transport mode the host-side process opens the device that
     * corresponds to the DPU-facing representor entry from topology. This
     * matches the deployment the user validated with the DOCA wrapper tests.
     * Fall back to the older PF-based fields only if rep is absent.
     */
    host_dpu_transport_pci = (local_node->comch_rep_pci[0] != '\0') ?
        local_node->comch_rep_pci : local_node->comch_dev_pci;

    comch_dev = dup_string_or_default(host_dpu_transport_pci, NULL);
    dma_dev = dup_string_or_default(host_dpu_transport_pci, NULL);
    if(comch_dev == NULL || dma_dev == NULL) {
        free(comch_dev);
        free(dma_dev);
        return -1;
    }

    free((void *)ctx->config.comch.dev_pci_addr);
    ctx->config.comch.dev_pci_addr = comch_dev;
    free((void *)ctx->config.dma.dev_pci_addr);
    ctx->config.dma.dev_pci_addr = dma_dev;
    return 0;
}

static int
build_local_id_maps(top_ctx_t *ctx)
{
    if(topology_collect_local_mappers(ctx->topology, &(ctx->local_mapper_ids),
        &(ctx->num_local_mapper)) < 0 ||
        topology_collect_local_reducers(ctx->topology, &(ctx->local_reducer_ids),
            &(ctx->num_local_reducer)) < 0) {
        return -1;
    }

    ctx->mapper_local_index = (int *)malloc(
        (size_t)ctx->num_mapper * sizeof(*ctx->mapper_local_index));
    ctx->reducer_local_index = (int *)malloc(
        (size_t)ctx->num_reducer * sizeof(*ctx->reducer_local_index));
    ctx->reducer_owner_worker = (int *)malloc(
        (size_t)ctx->num_reducer * sizeof(*ctx->reducer_owner_worker));
    if(ctx->mapper_local_index == NULL || ctx->reducer_local_index == NULL ||
        ctx->reducer_owner_worker == NULL) {
        return -1;
    }

    for(int i = 0; i < ctx->num_mapper; ++i) {
        ctx->mapper_local_index[i] = -1;
    }
    for(int i = 0; i < ctx->num_reducer; ++i) {
        ctx->reducer_local_index[i] = -1;
        ctx->reducer_owner_worker[i] = -1;
    }

    for(size_t i = 0; i < ctx->num_local_mapper; ++i) {
        ctx->mapper_local_index[ctx->local_mapper_ids[i]] = (int)i;
    }
    for(size_t i = 0; i < ctx->num_local_reducer; ++i) {
        ctx->reducer_local_index[ctx->local_reducer_ids[i]] = (int)i;
    }

    return 0;
}

static int
plan_workers(top_ctx_t *ctx)
{
    int cpu_count;

    if(ctx == NULL || ctx->config.num_worker_lcore <= 0 ||
        ctx->config.num_worker_lcore > TOP_MAX_WORKER) {
        return -1;
    }

    cpu_count = (int)sysconf(_SC_NPROCESSORS_ONLN);
    if(cpu_count <= 0 || ctx->config.num_worker_lcore > cpu_count) {
        return -1;
    }

    ctx->worker_count = ctx->config.num_worker_lcore;
    ctx->workers = (top_worker_plan_t *)calloc((size_t)ctx->worker_count,
        sizeof(*(ctx->workers)));
    if(ctx->workers == NULL) {
        return -1;
    }

    for(int wid = 0; wid < ctx->worker_count; ++wid) {
        size_t mapper_count;
        size_t reducer_count;
        size_t mapper_pos;
        size_t reducer_pos;

        ctx->workers[wid].worker_id = wid;
        ctx->workers[wid].cpu_core = wid;

        mapper_count = 0;
        reducer_count = 0;
        for(size_t i = 0; i < ctx->num_local_mapper; ++i) {
            if((int)(i % (size_t)ctx->worker_count) == wid) {
                ++mapper_count;
            }
        }
        for(size_t i = 0; i < ctx->num_local_reducer; ++i) {
            if((int)(i % (size_t)ctx->worker_count) == wid) {
                ++reducer_count;
            }
        }

        if(mapper_count > 0) {
            ctx->workers[wid].mapper_ids = (int *)calloc(mapper_count,
                sizeof(int));
        }
        if(reducer_count > 0) {
            ctx->workers[wid].reducer_ids = (int *)calloc(reducer_count,
                sizeof(int));
        }
        if((mapper_count > 0 && ctx->workers[wid].mapper_ids == NULL) ||
            (reducer_count > 0 && ctx->workers[wid].reducer_ids == NULL)) {
            return -1;
        }

        mapper_pos = 0;
        reducer_pos = 0;
        for(size_t i = 0; i < ctx->num_local_mapper; ++i) {
            if((int)(i % (size_t)ctx->worker_count) == wid) {
                ctx->workers[wid].mapper_ids[mapper_pos++] =
                    ctx->local_mapper_ids[i];
            }
        }
        for(size_t i = 0; i < ctx->num_local_reducer; ++i) {
            int rid;

            if((int)(i % (size_t)ctx->worker_count) != wid) {
                continue;
            }

            rid = ctx->local_reducer_ids[i];
            ctx->workers[wid].reducer_ids[reducer_pos++] = rid;
            ctx->reducer_owner_worker[rid] = wid;
        }

        ctx->workers[wid].num_mapper_ids = mapper_count;
        ctx->workers[wid].num_reducer_ids = reducer_count;
    }

    return 0;
}

static int
/* Retain mapper shards before canonicalizing the full-input reference. */
generate_input(runtime_t *rt)
{
    top_ctx_t *ctx = &(rt->ctx);
    kv_pair_t *global_data;
    int *key_pool;
    int generated;
    size_t global_kv_count;
    size_t local_offset;
    size_t mapper_span_bytes;

    if(ctx == NULL || ctx->config.input.pairs_per_mapper <= 0 ||
        ctx->num_mapper <= 0 ||
        ctx->config.input.distinct_keys <= 0) {
        return -1;
    }

    global_kv_count = (size_t)ctx->config.input.pairs_per_mapper *
        (size_t)ctx->num_mapper;
    if(global_kv_count == 0 || global_kv_count > (size_t)INT_MAX) {
        return -1;
    }

    ctx->input_kv_count = (size_t)ctx->config.input.pairs_per_mapper *
        ctx->num_local_mapper;
    ctx->input_data = (kv_pair_t *)calloc(ctx->input_kv_count ? ctx->input_kv_count : 1,
        sizeof(*(ctx->input_data)));
    if(ctx->input_data == NULL) {
        return -1;
    }

    global_data = (kv_pair_t *)calloc(global_kv_count, sizeof(*global_data));
    if(global_data == NULL) {
        return -1;
    }

    srand(ctx->config.input.seed);
    key_pool = NULL;
    if(top_query_mode(ctx->config.mode)) {
        for(size_t i = 0; i < global_kv_count; ++i)
            global_data[i] = top_query_generate(ctx->config.mode, (uint32_t)i,
                ctx->config.input.seed, ctx->config.input.distinct_keys);
        generated = (int)global_kv_count;
    } else if(ctx->config.mode == TOP_MODE_FILTER &&
        ctx->config.input.distribution == TOP_INPUT_UNIFORM) {
        /* Match the filter workload's dense, per-mapper cyclic key domain. */
        for(size_t i = 0; i < global_kv_count; ++i) {
            size_t position = i % (size_t)ctx->config.input.pairs_per_mapper;
            global_data[i].key = (int)(position % (size_t)ctx->config.input.distinct_keys);
            global_data[i].val = 1;
        }
        generated = (int)global_kv_count;
    } else if(ctx->config.mode == TOP_MODE_SORT &&
        ctx->config.input.distribution == TOP_INPUT_UNIFORM &&
        ctx->config.input.distinct_keys == INT_MAX) {
        /* Sort's default key domain is intentionally unbounded.  Building a
         * key pool for INT_MAX distinct keys would consume gigabytes and is
         * neither needed nor representative: generate random int32 keys
         * directly instead. */
        for(size_t i = 0; i < global_kv_count; ++i) {
            uint32_t random_key = ((uint32_t)rand() << 16) ^ (uint32_t)rand();

            global_data[i].key = (int)(random_key & INT_MAX);
            global_data[i].val = 1;
        }
        generated = (int)global_kv_count;
    } else {
        key_pool = generate_key_pool(ctx->config.input.distinct_keys);
        if(key_pool == NULL) {
            free(global_data);
            return -1;
        }

        if(ctx->config.input.distribution == TOP_INPUT_ZIPF) {
        generated = generate_zipf_kv_pairs(global_data, (int)global_kv_count,
            ctx->config.input.distinct_keys,
            ctx->config.input.zipf_skew, ctx->config.input.order_mode,
            key_pool);
        } else {
            generated = generate_uniform_kv_pairs(global_data, (int)global_kv_count,
                ctx->config.input.distinct_keys,
                key_pool, ctx->config.input.uniform_mode);
        }
    }
    free(key_pool);
    if(generated <= 0) {
        free(global_data);
        return -1;
    }


    mapper_span_bytes = (size_t)ctx->config.input.pairs_per_mapper *
        sizeof(*(ctx->input_data));
    local_offset = 0;
    for(size_t i = 0; i < ctx->num_local_mapper; ++i) {
        size_t global_offset;
        int mid;

        mid = ctx->local_mapper_ids[i];
        global_offset = (size_t)ctx->local_mapper_ids[i] *
            (size_t)ctx->config.input.pairs_per_mapper;
        memcpy(ctx->input_data + local_offset, global_data + global_offset,
            mapper_span_bytes);
        top_statistics_record_mapper_prepared(&rt->stats, mid, mapper_span_bytes);
        local_offset += (size_t)ctx->config.input.pairs_per_mapper;
    }

    int reference_rc = top_reference_prepare(ctx, global_data, global_kv_count);
    free(global_data);
    return reference_rc;
}

static int
init_reducer_runtime(runtime_t *rt)
{
    aggregator_array_config_t cfg;
    size_t reducer_count;

    reducer_count = rt->ctx.num_local_reducer;
    if(reducer_count == 0) {
        return 0;
    }

    rt->reducers = (reducer_runtime_t *)calloc(reducer_count,
        sizeof(*(rt->reducers)));
    rt->ctx.results = (top_reducer_result_t *)calloc(reducer_count,
        sizeof(*(rt->ctx.results)));
    rt->ctx.reducer_completed = (bool *)calloc(reducer_count,
        sizeof(*(rt->ctx.reducer_completed)));
    rt->ctx.tcp_recv_counters = (block_counter_recv_t *)calloc(
        reducer_count * (size_t)rt->ctx.num_mapper,
        sizeof(*(rt->ctx.tcp_recv_counters)));
    rt->ctx.tcp_scope_counters = (block_counter_recv_t *)calloc(
        reducer_count, sizeof(*(rt->ctx.tcp_scope_counters)));
    rt->ctx.dpu_recv_counters = (block_counter_recv_t *)calloc(
        reducer_count, sizeof(*(rt->ctx.dpu_recv_counters)));
    if(rt->reducers == NULL || rt->ctx.results == NULL ||
        rt->ctx.reducer_completed == NULL || rt->ctx.tcp_recv_counters == NULL ||
        rt->ctx.tcp_scope_counters == NULL ||
        rt->ctx.dpu_recv_counters == NULL) {
        return -1;
    }

    for(size_t i = 0; i < rt->ctx.num_local_reducer; ++i) {
        if(rt->ctx.config.mode == TOP_MODE_TOPK &&
            top_topk_init(&rt->reducers[i].topk, rt->ctx.config.query.k)) return -1;
        if(rt->ctx.config.mode == TOP_MODE_SKYLINE &&
            top_skyline_init(&rt->reducers[i].skyline, rt->ctx.config.query.run_pairs)) return -1;
        rt->reducers[i].global_rid = rt->ctx.local_reducer_ids[i];
        rt->reducers[i].local_index = (int)i;
        block_counter_recv_init(&(rt->ctx.tcp_scope_counters[i]));
        block_counter_recv_set(&(rt->ctx.tcp_scope_counters[i]),
            rt->ctx.num_mapper - 1);
        block_counter_recv_init(&(rt->ctx.dpu_recv_counters[i]));
    }
    for(size_t i = 0; i < rt->ctx.num_local_reducer * (size_t)rt->ctx.num_mapper; ++i) {
        block_counter_recv_init(&(rt->ctx.tcp_recv_counters[i]));
    }

    if(rt->ctx.config.mode == TOP_MODE_REDUCE ||
        rt->ctx.config.mode == TOP_MODE_DISTINCT) {
        memset(&cfg, 0, sizeof(cfg));
        cfg = rt->ctx.config.host_reducer_aggr_config;
        normalize_reducer_aggr_config(rt, &cfg);
        rt->ctx.final_aggregator = aggregator_array_init(&cfg);
        if(rt->ctx.final_aggregator == NULL) {
            return -1;
        }
    } else if(rt->ctx.config.mode == TOP_MODE_SORT) {
        rt->ctx.final_sorter = (struct sorter_array *)sorter_array_init(
            (int)rt->ctx.num_local_reducer);
        if(rt->ctx.final_sorter == NULL) {
            return -1;
        }
    }

    return 0;
}

static int
prepare_worker_runtime(runtime_t *rt)
{
    int initialized_queues;

    if(top_control_init(&rt->control) != 0) return -1;

    rt->worker_queues = (block_queue_t *)calloc((size_t)rt->ctx.worker_count,
        sizeof(*(rt->worker_queues)));
    rt->workers = (worker_runtime_t *)calloc((size_t)rt->ctx.worker_count,
        sizeof(*(rt->workers)));
    if(rt->worker_queues == NULL || rt->workers == NULL) {
        return -1;
    }

    initialized_queues = 0;
    for(int wid = 0; wid < rt->ctx.worker_count; ++wid) {
        if(block_queue_init(&(rt->worker_queues[wid])) < 0) {
            for(int i = 0; i < initialized_queues; ++i) {
                block_queue_destroy(&(rt->worker_queues[i]));
            }
            return -1;
        }
        ++initialized_queues;
        rt->workers[wid].rt = rt;
        rt->workers[wid].plan = &(rt->ctx.workers[wid]);
    }

    return 0;
}

static int
publish_run_state(runtime_t *rt, const char *name, const top_validation_summary_t *validation)
{
    const char *dir = rt->ctx.config.run.control_dir;
    if(dir == NULL || dir[0] == '\0') return 0;
    if(mkdir_p(dir) != 0) return -1;
    FILE *fp = top_control_open(dir, name);
    if(fp == NULL) return -1;
    const char *modes[] = {"none", "reduce", "distinct", "sort", "filter", "topk", "skyline", "semijoin"};
    const char *validations[] = {"none", "host", "master"};
    top_ctx_t *ctx = &rt->ctx;
    fprintf(fp, "{\"pid\":%ld,\"node_id\":%d,\"mode\":\"%s\",\"validation_mode\":\"%s\","
        "\"partitioner\":\"%s\",\"reduce_fn\":\"%s\",\"num_mapper\":%d,\"num_reducer\":%d,"
        "\"pairs_per_mapper\":%d,\"input_pairs\":%zu,\"seed\":%u,\"distinct_keys\":%d,"
        "\"distribution\":%d,\"zipf_skew\":%.17g,\"uniform_mode\":%d,\"order_mode\":%d,",
        (long)getpid(), ctx->topology->local_node_id, modes[ctx->config.mode], validations[ctx->config.validation_mode],
        ctx->config.partitioner == TOP_PARTITIONER_CONSTANT ? "constant" : ctx->config.partitioner == TOP_PARTITIONER_RANGE ? "range" : "hash", top_reference_reduce_name(ctx),
        ctx->num_mapper, ctx->num_reducer, ctx->config.input.pairs_per_mapper, ctx->input_kv_count,
        ctx->config.input.seed, ctx->config.input.distinct_keys, ctx->config.input.distribution,
        ctx->config.input.zipf_skew, ctx->config.input.uniform_mode, ctx->config.input.order_mode);
    if(ctx->config.mode == TOP_MODE_FILTER)
        fprintf(fp, "\"filter_field\":%d,\"filter_min\":%d,\"filter_max\":%d,",
            ctx->config.filter.field, ctx->config.filter.min, ctx->config.filter.max);
    if(top_query_mode(ctx->config.mode)) {
        fprintf(fp, "\"topk_k\":%llu,\"result_ready_ns\":%llu,", (unsigned long long)ctx->config.query.k,
            (unsigned long long)rt->result_ready_ns);
        if(ctx->config.mode == TOP_MODE_SEMIJOIN)
            fprintf(fp, "\"build_digest\":\"%s\",\"build_count\":%zu,\"build_setup_ns\":%llu,",
                ctx->config.query.build_digest, ctx->build.count, (unsigned long long)rt->build_setup_ns);
    }
    fprintf(fp, "\"mapper_ids\":[");
    for(size_t i = 0; i < ctx->num_local_mapper; ++i)
        fprintf(fp, "%s%d", i ? "," : "", ctx->local_mapper_ids[i]);
    fprintf(fp, "],\"reducers\":[");
    for(size_t i = 0; i < ctx->num_local_reducer; ++i) {
        size_t count = validation ? ctx->results[i].count : 0;
        fprintf(fp, "%s{\"rid\":%d,\"count\":%zu}", i ? "," : "", ctx->local_reducer_ids[i], count);
    }
    fprintf(fp, "],\"target_ns\":%llu,\"start_ns\":%llu,\"end_ns\":%llu,\"local_duration_ns\":%llu,"
        "\"validation\":\"%s\",\"checked_reducers\":%zu,\"checked_pairs\":%zu}\n",
        (unsigned long long)rt->control.target_ns, (unsigned long long)rt->control.start_ns,
        (unsigned long long)rt->control.end_ns,
        (unsigned long long)(rt->control.end_monotonic_ns - rt->control.start_monotonic_ns),
        validation ? validation->status : "not_run", validation ? validation->checked_reducers : 0,
        validation ? validation->checked_pairs : 0);
    return top_control_publish(fp, dir, name);
}

static int
run_worker_runtime(runtime_t *rt)
{
    pthread_t *threads;

    if(rt == NULL || rt->worker_queues == NULL || rt->workers == NULL) {
        return -1;
    }

    threads = (pthread_t *)calloc((size_t)rt->ctx.worker_count, sizeof(*threads));
    if(threads == NULL) {
        return -1;
    }

    for(int wid = 0; wid < rt->ctx.worker_count; ++wid) {
        if(pthread_create(&threads[wid], NULL, worker_thread_main,
            &(rt->workers[wid])) != 0) {
            rt->ctx.force_quit = 1;
            for(int i = 0; i < wid; ++i) {
                pthread_join(threads[i], NULL);
            }
            free(threads);
            return -1;
        }
    }

    if(top_control_ready(&rt->control, rt->ctx.worker_count, &rt->ctx.force_quit) != 0 ||
       publish_run_state(rt, "ready.json", NULL) != 0 ||
       top_control_release(&rt->control, rt->ctx.config.run.control_dir, &rt->ctx.force_quit) != 0)
        rt->ctx.force_quit = 1;
    for(int wid = 0; wid < rt->ctx.worker_count; ++wid) pthread_join(threads[wid], NULL);

    free(threads);
    return 0;
}


static int
open_run_log(runtime_t *rt)
{
    char path[PATH_MAX];

    if(rt == NULL || rt->ctx.config.output.dir == NULL) {
        return -1;
    }
    if(mkdir_p(rt->ctx.config.output.dir) < 0) {
        return -1;
    }

    snprintf(path, sizeof(path), "%s/run.log", rt->ctx.config.output.dir);
    rt->run_log_fp = fopen(path, "w");
    return (rt->run_log_fp != NULL) ? 0 : -1;
}

static int
write_results(runtime_t *rt)
{
    char path[PATH_MAX];
    FILE *fp;

    if(top_reference_export(&rt->ctx) != 0) return -1;
    if(!rt->ctx.config.output.write_results) return 0;

    if(mkdir_p(rt->ctx.config.output.dir) < 0) {
        return -1;
    }

    for(size_t i = 0; i < rt->ctx.num_local_reducer; ++i) {
        snprintf(path, sizeof(path), "%s/%s_%d.txt",
            rt->ctx.config.output.dir, rt->ctx.config.output.prefix,
            rt->reducers[i].global_rid);
        fp = fopen(path, "w");
        if(fp == NULL) {
            return -1;
        }
        for(size_t j = 0; j < rt->ctx.results[i].count; ++j) {
            kv_pair_t pair;
            if(top_result_read(&rt->ctx.results[i], j, &pair, 1) ||
                fprintf(fp, "(%d,%d)\n", pair.key, pair.val) < 0) {
                fclose(fp);
                return -1;
            }
        }
        if(fclose(fp) != 0) return -1;
    }

    return 0;
}

static void
destroy_runtime(runtime_t *rt)
{
    if(rt == NULL) {
        return;
    }

    if(rt->ctx.config.transport == TOP_TRANSPORT_DPU) {
        dpu_transport_destroy(rt);
    } else {
        tcp_transport_destroy(rt);
    }
    if(rt->control.initialized) pthread_mutex_destroy(&rt->control.mutex);

    if(rt->worker_queues != NULL) {
        for(int wid = 0; wid < rt->ctx.worker_count; ++wid) {
            block_queue_close(&(rt->worker_queues[wid]));
            block_queue_destroy(&(rt->worker_queues[wid]));
        }
    }

    aggregator_array_destroy(&(rt->ctx.final_aggregator));
    sorter_array_destroy((sorter_array_t **)&(rt->ctx.final_sorter));

    for(size_t i = 0; i < rt->ctx.num_local_reducer; ++i) {
        if(rt->ctx.results != NULL) {
            free(rt->ctx.results[i].pairs);
            if(rt->ctx.results[i].stream) fclose(rt->ctx.results[i].stream);
        }
        if(rt->reducers != NULL) {
            result_buffer_destroy(&(rt->reducers[i].buffer));
            top_topk_destroy(&rt->reducers[i].topk);
            top_skyline_destroy(&rt->reducers[i].skyline);
        }
    }

    free(rt->ctx.results);
    free(rt->ctx.reducer_completed);
    free(rt->ctx.tcp_recv_counters);
    free(rt->ctx.tcp_scope_counters);
    free(rt->ctx.dpu_recv_counters);
    free(rt->reducers);
    free(rt->worker_queues);
    free(rt->workers);

    free(rt->ctx.input_data);
    free(rt->ctx.local_mapper_ids);
    free(rt->ctx.local_reducer_ids);
    free(rt->ctx.mapper_local_index);
    free(rt->ctx.reducer_local_index);
    free(rt->ctx.reducer_owner_worker);

    if(rt->ctx.workers != NULL) {
        for(int wid = 0; wid < rt->ctx.worker_count; ++wid) {
            free(rt->ctx.workers[wid].mapper_ids);
            free(rt->ctx.workers[wid].reducer_ids);
        }
    }
    free(rt->ctx.workers);

    if(rt->run_log_fp != NULL) {
        fclose(rt->run_log_fp);
        rt->run_log_fp = NULL;
    }
    top_statistics_destroy(&(rt->stats));

    if(rt->reducer_pacer.initialized) {
        pthread_mutex_destroy(&rt->reducer_pacer.mutex);
        rt->reducer_pacer.initialized = false;
    }
    if(rt->input_pacer.initialized) {
        pthread_mutex_destroy(&rt->input_pacer.mutex);
        rt->input_pacer.initialized = false;
    }

    top_membership_destroy(&rt->ctx.build);
    topology_destroy(&(rt->ctx.topology));
    top_config_parser_free(&(rt->ctx.config));
}

static int
validate_host_config(top_ctx_t *ctx)
{
    int pairs_per_mapper;
    int total_entries;

    if(ctx == NULL || ctx->topology == NULL ||
        ctx->config.topology_path == NULL ||
        ctx->config.block_size <= sizeof(struct block_metadata_t) ||
        ctx->config.num_worker_lcore <= 0 ||
        ctx->config.num_worker_lcore > TOP_MAX_WORKER) {
        return -1;
    }

    if(ctx->config.transport != TOP_TRANSPORT_TCP &&
        ctx->config.transport != TOP_TRANSPORT_DPU) {
        return -1;
    }
#if !TOP_HOST_WITH_DOCA
    if(ctx->config.transport == TOP_TRANSPORT_DPU) {
        return -1;
    }
#endif
    if(ctx->config.host_mapper_computation_ratio < 0.0 ||
        ctx->config.host_mapper_computation_ratio > 1.0 ||
        ctx->config.dpu_mapper_computation_ratio < 0.0 ||
        ctx->config.dpu_mapper_computation_ratio > 1.0) {
        return -1;
    }
    if(ctx->config.partitioner != TOP_PARTITIONER_HASH &&
        ctx->config.partitioner != TOP_PARTITIONER_RANGE &&
        ctx->config.partitioner != TOP_PARTITIONER_CONSTANT) {
        return -1;
    }
    if(ctx->config.mode == TOP_MODE_SORT &&
        ctx->config.partitioner != TOP_PARTITIONER_RANGE) {
        return -1;
    }

    if(ctx->num_mapper <= 0 || ctx->num_reducer <= 0) {
        return -1;
    }

    if(ctx->config.input.num_mapper > 0 &&
        ctx->config.input.num_mapper != ctx->num_mapper) {
        return -1;
    }
    if(ctx->config.input.num_reducer > 0 &&
        ctx->config.input.num_reducer != ctx->num_reducer) {
        return -1;
    }
    ctx->config.input.num_mapper = ctx->num_mapper;
    ctx->config.input.num_reducer = ctx->num_reducer;

    total_entries = ctx->config.input.total_entries;
    pairs_per_mapper = ctx->config.input.pairs_per_mapper;
    if(total_entries > 0) {
        if(total_entries % ctx->num_mapper != 0) {
            return -1;
        }
        if(pairs_per_mapper > 0 &&
            pairs_per_mapper != total_entries / ctx->num_mapper) {
            return -1;
        }
        pairs_per_mapper = total_entries / ctx->num_mapper;
    } else if(pairs_per_mapper > 0) {
        if((uint64_t)pairs_per_mapper > (uint64_t)INT_MAX /
            (uint64_t)ctx->num_mapper) {
            return -1;
        }
        total_entries = pairs_per_mapper * ctx->num_mapper;
    } else {
        return -1;
    }

    if(pairs_per_mapper <= 0 || total_entries <= 0) {
        return -1;
    }
    ctx->config.input.pairs_per_mapper = pairs_per_mapper;
    ctx->config.input.total_entries = total_entries;

    if(ctx->config.input.distinct_keys <= 0) {
        ctx->config.input.distinct_keys = pairs_per_mapper;
    }
    if(ctx->config.input.distinct_keys <= 0) {
        return -1;
    }

    return 0;
}

int
main(int argc, char **argv)
{
    runtime_t rt;
    struct sigaction sa;
    double shuffle_time_sec;
    int worker_run_ok;
    int status;

    if(argc < 2) {
        fprintf(stderr,
            "Usage: top_host <config_file> [--set <key>=<value>]...\n");
        return EXIT_FAILURE;
    }

#if TOP_HOST_WITH_DOCA
    (void)doca_log_backend_create_standard();
#endif

    memset(&rt, 0, sizeof(rt));
    rt.tcp.listener_fd = -1;
    g_runtime = &rt;
    status = EXIT_FAILURE;
    worker_run_ok = 0;

    if(top_config_load_file(argv[1], &(rt.ctx.config)) < 0) {
        fprintf(stderr, "top_host: failed to load config file %s\n", argv[1]);
        destroy_runtime(&rt);
        return EXIT_FAILURE;
    }
    /* An unknown key or a bad value aborts the run: an override that silently
     * did nothing would misattribute every measurement taken afterwards. */
    for(int argi = 2; argi < argc; argi += 2) {
        if(strcmp(argv[argi], "--set") != 0) {
            fprintf(stderr, "top_host: unexpected argument '%s'\n", argv[argi]);
            destroy_runtime(&rt);
            return EXIT_FAILURE;
        }
        if(argi + 1 >= argc) {
            fprintf(stderr, "top_host: --set needs a <key>=<value>\n");
            destroy_runtime(&rt);
            return EXIT_FAILURE;
        }
        if(top_config_apply_override(&(rt.ctx.config), argv[argi + 1],
            (unsigned int)(argi / 2)) < 0) {
            destroy_runtime(&rt);
            return EXIT_FAILURE;
        }
    }
    if(top_config_validate(&rt.ctx.config) < 0) {
        destroy_runtime(&rt);
        return EXIT_FAILURE;
    }
    if((rt.ctx.config.mode == TOP_MODE_REDUCE ||
        rt.ctx.config.mode == TOP_MODE_DISTINCT) &&
        rt.ctx.config.host_reducer_aggr_config.type !=
            AGGR_HASHMAP_UNLIMITED) {
        fprintf(stderr,
            "top_host: host_reducer.type must be hashmap_unlimited for "
            "an exact final result; tune its hashmap bucket parameters "
            "instead\n");
        destroy_runtime(&rt);
        return EXIT_FAILURE;
    }
    if(load_topology(&(rt.ctx)) < 0) {
        fprintf(stderr, "top_host: failed to load topology from %s\n",
            rt.ctx.config.topology_path != NULL ? rt.ctx.config.topology_path : "(null)");
        destroy_runtime(&rt);
        return EXIT_FAILURE;
    }
    if(normalize_config(&(rt.ctx)) < 0) {
        fprintf(stderr, "top_host: failed to normalize config\n");
        destroy_runtime(&rt);
        return EXIT_FAILURE;
    }
    if(validate_host_config(&(rt.ctx)) < 0) {
        fprintf(stderr, "top_host: config validation failed\n");
        destroy_runtime(&rt);
        return EXIT_FAILURE;
    }
    if(build_local_id_maps(&(rt.ctx)) < 0) {
        fprintf(stderr, "top_host: failed to build local mapper/reducer maps\n");
        destroy_runtime(&rt);
        return EXIT_FAILURE;
    }
    if(plan_workers(&(rt.ctx)) < 0) {
        fprintf(stderr, "top_host: failed to plan workers\n");
        destroy_runtime(&rt);
        return EXIT_FAILURE;
    }
    if(open_run_log(&rt) < 0) {
        fprintf(stderr, "top_host: failed to open run log in %s\n",
            rt.ctx.config.output.dir);
        destroy_runtime(&rt);
        return EXIT_FAILURE;
    }
    runtime_log(&rt, "INFO", "config loaded: mode=%d transport=%d mappers=%d reducers=%d workers=%d",
        rt.ctx.config.mode, rt.ctx.config.transport, rt.ctx.num_mapper,
        rt.ctx.num_reducer, rt.ctx.config.num_worker_lcore);
    if(top_statistics_init(&(rt.stats), rt.ctx.num_mapper, rt.ctx.num_reducer,
        rt.ctx.num_local_reducer) < 0) {
        runtime_log(&rt, "ERROR", "failed to initialize statistics module");
        fprintf(stderr, "top_host: failed to initialize statistics module\n");
        destroy_runtime(&rt);
        return EXIT_FAILURE;
    }

    rt.ctx.max_kv_per_block = (rt.ctx.config.block_size -
        sizeof(struct block_metadata_t)) / sizeof(kv_pair_t);
    if(rt.ctx.max_kv_per_block == 0) {
        runtime_log(&rt, "ERROR", "block_size %llu is too small for kv payload",
            (unsigned long long)rt.ctx.config.block_size);
        fprintf(stderr, "top_host: block_size is too small for any kv pairs\n");
        destroy_runtime(&rt);
        return EXIT_FAILURE;
    }
    if(host_reducer_pacer_init(&rt) < 0) {
        runtime_log(&rt, "ERROR", "failed to initialize host reducer pacer");
        fprintf(stderr, "top_host: failed to initialize host reducer pacer\n");
        destroy_runtime(&rt);
        return EXIT_FAILURE;
    }
    if(host_input_pacer_init(&rt) < 0) {
        runtime_log(&rt, "ERROR", "failed to initialize host input pacer");
        fprintf(stderr, "top_host: failed to initialize host input pacer\n");
        destroy_runtime(&rt);
        return EXIT_FAILURE;
    }

    if(rt.ctx.config.mode == TOP_MODE_SEMIJOIN) {
        uint64_t started = host_monotonic_ns();
        if(top_membership_load(&rt.ctx.build, rt.ctx.config.query.build_path,
            rt.ctx.config.query.build_digest, rt.ctx.config.query.build_budget_bytes, 0, 0)) {
            fprintf(stderr, "top_host: invalid or oversized semijoin build snapshot\n");
            destroy_runtime(&rt); return EXIT_FAILURE;
        }
        rt.build_setup_ns = host_monotonic_ns() - started;
    }
    if(generate_input(&rt) < 0) {
        runtime_log(&rt, "ERROR", "failed to generate input");
        fprintf(stderr, "top_host: failed to generate input\n");
        destroy_runtime(&rt);
        return EXIT_FAILURE;
    }
    runtime_log(&rt, "INFO", "input prepared: local_mappers=%zu local_reducers=%zu prepared_kv_bytes=%zu",
        rt.ctx.num_local_mapper, rt.ctx.num_local_reducer,
        rt.stats.total_prepared_bytes);
    if(init_reducer_runtime(&rt) < 0) {
        runtime_log(&rt, "ERROR", "failed to initialize reducer runtime");
        fprintf(stderr, "top_host: failed to initialize reducer runtime\n");
        destroy_runtime(&rt);
        return EXIT_FAILURE;
    }

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = top_signal_handler;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    if(rt.ctx.config.transport == TOP_TRANSPORT_DPU) {
        if(dpu_transport_init(&rt) < 0) {
            runtime_log(&rt, "ERROR", "failed to initialize DPU transport");
            fprintf(stderr,
                "top_host: failed to initialize DPU transport; check sudo/device permissions, PCI BDFs, and Comch server reachability\n");
            destroy_runtime(&rt);
            return EXIT_FAILURE;
        }
        runtime_log(&rt, "INFO", "DPU transport initialized");
    } else {
        if(tcp_transport_init(&rt) < 0) {
            runtime_log(&rt, "ERROR", "failed to initialize TCP transport");
            fprintf(stderr, "top_host: failed to initialize TCP transport\n");
            destroy_runtime(&rt);
            return EXIT_FAILURE;
        }
        runtime_log(&rt, "INFO", "TCP transport initialized");
    }

    if(prepare_worker_runtime(&rt) < 0) {
        runtime_log(&rt, "ERROR", "failed to prepare worker runtime");
        fprintf(stderr, "top_host: failed to prepare worker runtime\n");
        destroy_runtime(&rt);
        return EXIT_FAILURE;
    }
    runtime_log(&rt, "INFO", "worker runtime prepared");

    runtime_log(&rt, "INFO", "launching worker runtime");

    if(run_worker_runtime(&rt) == 0 && !rt.ctx.force_quit) {
        shuffle_time_sec = (double)(rt.control.end_monotonic_ns - rt.control.start_monotonic_ns) / 1e9;
        printf("shuffle_time_sec=%.6f\n", shuffle_time_sec);
        runtime_log(&rt, "INFO", "worker runtime completed: shuffle_time_sec=%.6f stats_shuffle_time_sec=%.6f",
            shuffle_time_sec, top_statistics_shuffle_elapsed_sec(&(rt.stats)));
        worker_run_ok = 1;
    } else {
        runtime_log(&rt, "ERROR", "worker runtime did not complete cleanly force_quit=%d",
            (int)rt.ctx.force_quit);
    }

    {
        top_validation_summary_t validation;
        char report_path[PATH_MAX];
        int validation_rc;
        int write_rc;
        int report_rc;

        /* Top-k candidate export belongs to the operator, reference checks do not. */
        write_rc = rt.ctx.config.mode == TOP_MODE_TOPK ? write_results(&rt) : 0;
        rt.result_ready_ns = top_realtime_ns();
        validation_rc = top_reference_validate(&rt.ctx, &validation);
        runtime_log(&rt, validation.valid ? "INFO" : "ERROR",
            "validation %s: %s",
            validation.status,
            validation.detail[0] != '\0' ? validation.detail : "n/a");

        if(rt.ctx.config.mode != TOP_MODE_TOPK) write_rc = write_results(&rt);
        if(write_rc == 0) {
            runtime_log(&rt, "INFO", "requested reducer outputs prepared in %s",
                rt.ctx.config.output.dir);
        } else {
            runtime_log(&rt, "ERROR", "failed to write reducer outputs");
        }

        snprintf(report_path, sizeof(report_path), "%s/statistics_report.txt",
            rt.ctx.config.output.dir);
        report_rc = top_statistics_write_report(&(rt.stats), &(rt.ctx),
            report_path, &validation);
        if(report_rc == 0) {
            runtime_log(&rt, "INFO", "statistics report written to %s",
                report_path);
        } else {
            runtime_log(&rt, "ERROR", "failed to write statistics report");
        }

        if(worker_run_ok && validation_rc == 0 && validation.valid &&
            write_rc == 0 && report_rc == 0) {
            status = EXIT_SUCCESS;
            __atomic_store_n(&rt.workload_done, 1, __ATOMIC_RELEASE);
            if(publish_run_state(&rt, "done.json", &validation) != 0) status = EXIT_FAILURE;
        }
    }

    if(status == EXIT_SUCCESS && rt.ctx.config.run.control_dir != NULL &&
       rt.ctx.config.run.control_dir[0] != '\0') {
        runtime_log(&rt, "INFO", "DONE published; retaining communication resources until Master SIGINT");
        while(!rt.ctx.force_quit) top_control_pause();
        if(!shutdown_requested) status = EXIT_FAILURE;
    }
    destroy_runtime(&rt);
    return status;
}
