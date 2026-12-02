/*
 * benchmark_sweep_mr.c — multi-reducer multi-worker benchmark
 *
 * Extends benchmark_sweep.c to N workers, each acting as both Mapper i and
 * Reducer i.  The aggregator array has shape [N × N].  Workers exchange data
 * via per-worker thread-safe queues.  Two scheduling modes are supported:
 *   SCHED_BLOCKING    — worker completes all mapper work, then all reducer work
 *   SCHED_NONBLOCKING — mapper and reducer roles alternate at block granularity
 *
 * CLI: benchmark_sweep_mr [total_entries distinct_keys num_workers block_size sched_mode]
 */

#include <errno.h>
#include <float.h>
#include <limits.h>
#include <math.h>
#include <pthread.h>
#include <sched.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#include <aggregator/aggregator_array.h>
#include <aggregator/hashmap_aggregator.h>
#include <aggregator/kv_generator.h>
#include <kv_pair/kv_pair.h>
#include <block_counter/block_counter.h>
#include <block_metadata.h>
#include <mempool/mempool.h>

/* =========================================================================
 * Macros — mirrors benchmark_sweep.c, plus new multi-reducer additions
 * ========================================================================= */

#define DEFAULT_TOTAL_ENTRIES    100000000ULL
#define DEFAULT_DISTINCT_KEYS    524288
#define DEFAULT_NUM_WORKERS      8
#define DEFAULT_BLOCK_SIZE       8192
#define DEFAULT_SCHEDULE_MODE    0          /* 0=blocking, 1=nonblocking */

#define ZIPF_ALPHA_VALUE         1.0
#define UNIFORM_MODE_VALUE       0
#define ZIPF_ORDER_MODE_VALUE    0

#define CMS_DEPTH_VALUE          2
#define CMS_EST_INTERVAL_VALUE   10
#define CMS_AGING_INTERVAL_VALUE 0
#define F_CMS_DEPTH_VALUE        2
#define F_EST_INTERVAL_VALUE     10
#define F_CMS_AGING_INTERVAL_VALUE 0

#ifndef AUTO_CMS_RATIO
#define AUTO_CMS_RATIO           0.2
#endif

#ifndef MAPPER_HM_BUCKET_RATIO
#define MAPPER_HM_BUCKET_RATIO   2.0  /* previous default: 2 buckets/entry (~0.5 load factor) */
#endif

#ifndef REDUCER_HM_BUCKET_RATIO
#define REDUCER_HM_BUCKET_RATIO  0.1  /* previous default: same scale-1 ratio as mapper hashmaps */
#endif

#ifndef ENABLE_NETWORK_PENALTY
#define ENABLE_NETWORK_PENALTY   1
#endif

#ifndef NETWORK_LINK_GBPS
#define NETWORK_LINK_GBPS        100
#endif

#ifndef TEST_RANGE_START_DENOMINATOR
#define TEST_RANGE_START_DENOMINATOR 256
#endif

#ifndef TEST_RANGE_END_DENOMINATOR
#define TEST_RANGE_END_DENOMINATOR 1
#endif

/* Inclusive power-of-two sweep: e.g. start=256 end=64 => 1/256, 1/128, 1/64. */
#define MAX_SWEEP_FACTORS        32
#define BASELINE_COUNT           7
#define DISTRO_COUNT             2
#define DUMP_CHUNK_SIZE          4096

#define SCHED_BLOCKING           0
#define SCHED_NONBLOCKING        1

/* Each mempool element holds one block of max(block_size, DUMP_CHUNK_SIZE) kv pairs */
#define BLOCK_POOL_SLOTS_PER_CELL 16   /* pre-allocated pool slots per (mid,rid) cell */

/* =========================================================================
 * Types mirrored from aggregator internals for memory calculation
 * ========================================================================= */

typedef struct _hm_entry_mirror {
    int key;
    int val;
    struct _hm_entry_mirror *next;
} hm_entry_mirror_t;

typedef struct {
    int num_buckets;
    int max_entries;
    int count;
    int (*reduce_fn)(int, int);
    hm_entry_mirror_t **buckets;
    pthread_mutex_t lock;
} hm_agg_mirror_t;

static unsigned int prev_prime_le(unsigned int n);

static double sanitize_hm_bucket_ratio(double ratio)
{
    return (ratio > 0.0) ? ratio : 2.0;
}

static int hm_bucket_count_for_entries(int entries, double hm_bucket_ratio)
{
    unsigned int raw;

    hm_bucket_ratio = sanitize_hm_bucket_ratio(hm_bucket_ratio);
    raw = (unsigned int)(hm_bucket_ratio * (double)entries);
    if (raw < 2u) raw = 2u;
    return (int)prev_prime_le(raw);
}

typedef struct {
    int key;
    int val;
    bool occupied;
} arr_slot_mirror_t;

typedef struct {
    int depth;
    int width;
    uint8_t *counters;
} cms_hdr_mirror_t;

typedef struct {
    int table_size;
    arr_slot_mirror_t *table;
    cms_hdr_mirror_t *cms;
    int aging_interval;
    int estimate_interval;
    int (*reduce_fn)(int, int);
    int insert_count;
    int cms_update_count;
    pthread_mutex_t lock;
} arr_agg_mirror_t;

typedef struct {
    int table_size;
    arr_slot_mirror_t *table;
    void *cms;
    int estimate_interval;
    int cms_update_count;
    int (*reduce_fn)(int, int);
    pthread_mutex_t lock;
} arr_shared_mirror_t;

#define HM_MEM_BYTES(buckets, entries) \
    (sizeof(hm_agg_mirror_t) \
     + (size_t)(buckets) * sizeof(hm_entry_mirror_t *) \
     + (size_t)(entries) * sizeof(hm_entry_mirror_t))

#define ARR_MEM_BYTES(table_size) \
    (sizeof(arr_agg_mirror_t) \
     + (size_t)(table_size) * sizeof(arr_slot_mirror_t))

#define CMS_MEM_BYTES(depth, width) \
    (sizeof(cms_hdr_mirror_t) \
     + (size_t)(depth) * (size_t)(width))

#define SHARED_ARR_MEM_BYTES(table_size) \
    (sizeof(arr_shared_mirror_t) \
     + (size_t)(table_size) * sizeof(arr_slot_mirror_t))

#define ATOMIC_CMS_MEM_BYTES(depth, width) \
    (32u + (size_t)(depth) * (size_t)(width))

/* =========================================================================
 * Benchmark metric and profile structures
 * ========================================================================= */

typedef struct {
    size_t memory_budget_bytes;
    int hm_buckets;
    int hm_entries;
    int d_table_size;
    int e_table_size;
    int f_table_size;
    int cms_width;
    int f_gcms_width;
    int g_gcms_width;
} size_profile_t;

typedef struct {
    size_t a_per_instance;
    size_t bc_per_instance;
    size_t d_per_instance;
    size_t e_per_instance;
    size_t f_per_instance;
    size_t f_shared_cms;
    size_t g_shared_cms;
} memory_profile_t;

typedef struct {
    double agg_time;
    double dump_time;
    double reduce_time;
    double net_io_time;
    double jct;
    double agg_rate;
    size_t out_len;        /* total kv pairs sent over network (bypass + dump) */
    size_t final_unique;   /* total unique keys after reduction across all reducers */
} metric_row_t;

static const char *g_baseline_labels[BASELINE_COUNT] = {"A", "B", "C", "D", "E", "F", "G"};
static const char *g_distro_labels[DISTRO_COUNT] = {"uniform", "zipf"};

typedef struct {
    aggregator_type_t type;
    int gcms_split_by_rid;
} baseline_spec_t;

/* =========================================================================
 * Thread-safe unbounded queue (linked list, avoids deadlock in blocking mode)
 * ========================================================================= */

typedef struct queue_node {
    kv_pair_t        *data;   /* NULL for FIN-only blocks */
    block_metadata_t  meta;
    struct queue_node *next;
} queue_node_t;

typedef struct {
    queue_node_t   *head;
    queue_node_t   *tail;
    int             count;
    pthread_mutex_t lock;
    pthread_cond_t  not_empty;
} tsqueue_t;

static void tsqueue_init(tsqueue_t *q)
{
    q->head = q->tail = NULL;
    q->count = 0;
    pthread_mutex_init(&q->lock, NULL);
    pthread_cond_init(&q->not_empty, NULL);
}

static void tsqueue_destroy(tsqueue_t *q)
{
    queue_node_t *n = q->head;
    while (n) {
        queue_node_t *next = n->next;
        free(n);
        n = next;
    }
    pthread_mutex_destroy(&q->lock);
    pthread_cond_destroy(&q->not_empty);
}

static void tsqueue_push(tsqueue_t *q, kv_pair_t *data, const block_metadata_t *meta)
{
    queue_node_t *node = (queue_node_t *)malloc(sizeof(queue_node_t));
    if (!node) {
        perror("tsqueue_push malloc");
        exit(1);
    }
    node->data = data;
    node->meta = *meta;
    node->next  = NULL;

    pthread_mutex_lock(&q->lock);
    if (q->tail) {
        q->tail->next = node;
    } else {
        q->head = node;
    }
    q->tail = node;
    q->count++;
    pthread_cond_signal(&q->not_empty);
    pthread_mutex_unlock(&q->lock);
}

/* Blocking pop — returns the node; caller must free it. */
static queue_node_t *tsqueue_pop(tsqueue_t *q)
{
    pthread_mutex_lock(&q->lock);
    while (q->count == 0) {
        pthread_cond_wait(&q->not_empty, &q->lock);
    }
    queue_node_t *node = q->head;
    q->head = node->next;
    if (!q->head) {
        q->tail = NULL;
    }
    q->count--;
    pthread_mutex_unlock(&q->lock);
    return node;
}

/* Non-blocking pop — returns NULL if empty. */
static queue_node_t *tsqueue_try_pop(tsqueue_t *q)
{
    pthread_mutex_lock(&q->lock);
    if (q->count == 0) {
        pthread_mutex_unlock(&q->lock);
        return NULL;
    }
    queue_node_t *node = q->head;
    q->head = node->next;
    if (!q->head) {
        q->tail = NULL;
    }
    q->count--;
    pthread_mutex_unlock(&q->lock);
    return node;
}

/* =========================================================================
 * Mapper state machine (for non-blocking mode)
 * ========================================================================= */

typedef enum {
    MS_PARTITION = 0,  /* scanning raw data, filling partition buffers */
    MS_FLUSH,          /* flushing partial partition buffers */
    MS_DUMP,           /* dumping aggregator cells */
    MS_FINS,           /* sending FIN sentinels */
    MS_DONE
} mapper_phase_t;

/* =========================================================================
 * Worker context
 * ========================================================================= */

typedef struct {
    int wid;                     /* worker id = mapper id = reducer id        */
    int num_workers;
    int schedule_mode;
    int block_size;              /* max kv pairs per block                    */

    /* Mapper input */
    const kv_pair_t *mapper_data;
    size_t           mapper_n;

    /* Shared aggregator array — shape [num_workers × num_workers] */
    aggregator_array_t *arr;

    /* All workers' recv queues (index by rid); send bypass/dump there */
    tsqueue_t *all_recv_queues;  /* array[num_workers] */

    /* Block counters indexed by rid (send) or mid (recv) */
    block_counter_send_t *send_ctrs;  /* [num_workers] */
    block_counter_recv_t *recv_ctrs;  /* [num_workers] */

    /* Global block-data mempool (thread-safe, shared across all workers) */
    mempool_t *block_pool;
    int        pool_ele_kv;     /* element capacity in kv pairs              */

    /* Reducer hashmap (per worker, unlimited, same as sweep.c reducer) */
    hashmap_aggregator_t *reducer_hm;
    int reducer_buckets;

    /* Timing (wall clock) */
    double t_start;
    double t_mapper_agg_done;
    double t_mapper_dump_done;
    double t_reducer_done;

    /* Counters */
    size_t total_sent_kv;   /* kv pairs sent over simulated network         */
    size_t final_unique;    /* unique keys aggregated at this reducer        */

    /* Barrier — all workers start mapper phase together */
    pthread_barrier_t *barrier;
} worker_ctx_t;

/* =========================================================================
 * Utility functions — mirrors benchmark_sweep.c
 * ========================================================================= */

static double now_s(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec + ts.tv_nsec * 1e-9;
}

static void timestamp_now(char *buf, size_t size)
{
    time_t raw = time(NULL);
    struct tm tm_info;
    localtime_r(&raw, &tm_info);
    strftime(buf, size, "%Y-%m-%d %H:%M:%S", &tm_info);
}

static void summary_printf(FILE *fp, const char *fmt, ...)
{
    char stamp[32];
    va_list ap;

    timestamp_now(stamp, sizeof(stamp));
    fprintf(stdout, "[%s] ", stamp);
    fprintf(fp,     "[%s] ", stamp);

    va_start(ap, fmt);
    vfprintf(stdout, fmt, ap);
    va_end(ap);

    va_start(ap, fmt);
    vfprintf(fp, fmt, ap);
    va_end(ap);

    fflush(stdout);
    fflush(fp);
}

static void pin_thread_to_core(int core_hint)
{
    long ncores = sysconf(_SC_NPROCESSORS_ONLN);
    if (ncores <= 0) {
        return;
    }
    int core = core_hint % (int)ncores;
    if (core < 0) {
        core += (int)ncores;
    }
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core, &cpuset);
    (void)sched_setaffinity(0, sizeof(cpuset), &cpuset);
}

static int reduce_to_one(int old_val, int new_val)
{
    (void)old_val;
    (void)new_val;
    return 1;
}

/* =========================================================================
 * Math helpers — verbatim from benchmark_sweep.c
 * ========================================================================= */

static int is_prime(unsigned int n)
{
    if (n < 2) return 0;
    if (n < 4) return 1;
    if ((n % 2u) == 0u || (n % 3u) == 0u) return 0;
    for (unsigned int i = 5; i * i <= n; i += 6) {
        if ((n % i) == 0u || (n % (i + 2u)) == 0u) return 0;
    }
    return 1;
}

static unsigned int prev_prime_le(unsigned int n)
{
    if (n <= 2u) return 2u;
    while (n > 2u && !is_prime(n)) n--;
    return n;
}

static size_t factor_budget(size_t max_budget_bytes, int denominator)
{
    size_t budget = (max_budget_bytes + (size_t)denominator - 1u) / (size_t)denominator;
    return budget > 0 ? budget : 1u;
}

static int is_power_of_two_int(int value)
{
    return value > 0 && (value & (value - 1)) == 0;
}

static int build_sweep_denominators(int denominators[MAX_SWEEP_FACTORS])
{
    const int start = TEST_RANGE_START_DENOMINATOR;
    const int end = TEST_RANGE_END_DENOMINATOR;
    int count = 0;

    if (!is_power_of_two_int(start) || !is_power_of_two_int(end) || start < end) {
        fprintf(stderr,
                "Invalid test range: start=%d end=%d. "
                "Both denominators must be positive powers of two with start >= end.\n",
                start, end);
        exit(1);
    }

    for (int denominator = start; denominator >= end; denominator >>= 1) {
        if (count >= MAX_SWEEP_FACTORS) {
            fprintf(stderr,
                    "Too many sweep factors in configured range 1/%d to 1/%d "
                    "(max supported=%d)\n",
                    start, end, MAX_SWEEP_FACTORS);
            exit(1);
        }
        denominators[count++] = denominator;
    }

    return count;
}

static void format_factor_label(int denominator, char *buf, size_t buf_size)
{
    if (denominator == 1) {
        snprintf(buf, buf_size, "1");
        return;
    }
    snprintf(buf, buf_size, "1/%d", denominator);
}

static void log_factor_order(FILE *summary,
                             const int *denominators,
                             int factor_count)
{
    char label[32];

    summary_printf(summary, "  factor order=");
    for (int i = 0; i < factor_count; i++) {
        format_factor_label(denominators[i], label, sizeof(label));
        summary_printf(summary, "%s%s", (i == 0) ? "" : ",", label);
    }
    summary_printf(summary, "\n");
}

static int compute_max_partition_distinct(const int *key_pool,
                                          int distinct_keys,
                                          int num_reducers)
{
    int *per_reducer;
    int max_distinct = 0;

    if (!key_pool || distinct_keys <= 0 || num_reducers <= 0) {
        return 1;
    }

    per_reducer = (int *)calloc((size_t)num_reducers, sizeof(int));
    if (!per_reducer) {
        perror("compute_max_partition_distinct calloc");
        exit(1);
    }

    for (int i = 0; i < distinct_keys; i++) {
        int rid = (int)((unsigned int)key_pool[i] % (unsigned int)num_reducers);
        per_reducer[rid]++;
    }

    for (int rid = 0; rid < num_reducers; rid++) {
        if (per_reducer[rid] > max_distinct) {
            max_distinct = per_reducer[rid];
        }
    }

    free(per_reducer);
    return max_distinct > 0 ? max_distinct : 1;
}

/* =========================================================================
 * Size / memory profile — verbatim from benchmark_sweep.c
 * ========================================================================= */

static size_profile_t make_size_profile(size_t memory_budget_bytes,
                                        int f_shared_cms_width,
                                        int g_shared_cms_width,
                                        double hm_bucket_ratio)
{
    size_profile_t p;
    unsigned int budget = (memory_budget_bytes > (size_t)UINT_MAX)
        ? UINT_MAX
        : (unsigned int)memory_budget_bytes;
    size_t hm_oh         = sizeof(hm_agg_mirror_t);
    size_t arr_oh        = sizeof(arr_agg_mirror_t);
    size_t cms_oh        = sizeof(cms_hdr_mirror_t);
    size_t shared_arr_oh = sizeof(arr_shared_mirror_t);
    unsigned int e_raw, d_raw, e_avail, e_cms_bytes, e_table_bytes;

    p.memory_budget_bytes = memory_budget_bytes;
    hm_bucket_ratio = sanitize_hm_bucket_ratio(hm_bucket_ratio);

    if (budget > hm_oh) {
        double bytes_per_entry =
            sizeof(hm_entry_mirror_t) + hm_bucket_ratio * (double)sizeof(hm_entry_mirror_t *);
        e_raw = (bytes_per_entry > 0.0)
            ? (unsigned int)((budget - (unsigned int)hm_oh) / bytes_per_entry)
            : 1u;
        if (e_raw < 2u) e_raw = 2u;
        p.hm_entries = (int)prev_prime_le(e_raw);
        d_raw = (unsigned int)(hm_bucket_ratio * (double)p.hm_entries);
        if (d_raw < 2u) d_raw = 2u;
        p.hm_buckets = (int)prev_prime_le(d_raw);
    } else {
        p.hm_entries = 2;
        p.hm_buckets = 2;
    }

    if (budget > arr_oh) {
        d_raw = (unsigned int)((budget - arr_oh) / sizeof(arr_slot_mirror_t));
        if (d_raw < 2u) d_raw = 2u;
        p.d_table_size = (int)prev_prime_le(d_raw);
    } else {
        p.d_table_size = 2;
    }

    if (budget > arr_oh + cms_oh) {
        e_avail      = budget - (unsigned int)(arr_oh + cms_oh);
        e_cms_bytes  = (unsigned int)(e_avail * AUTO_CMS_RATIO);
        e_table_bytes = e_avail - e_cms_bytes;
        p.cms_width  = (int)(e_cms_bytes / CMS_DEPTH_VALUE);
        if (p.cms_width < 1) p.cms_width = 1;
        d_raw = e_table_bytes / (unsigned int)sizeof(arr_slot_mirror_t);
        if (d_raw < 2u) d_raw = 2u;
        p.e_table_size = (int)prev_prime_le(d_raw);
    } else {
        p.cms_width    = 1;
        p.e_table_size = 2;
    }

    if (budget > shared_arr_oh) {
        d_raw = (unsigned int)((budget - shared_arr_oh) / sizeof(arr_slot_mirror_t));
        if (d_raw < 2u) d_raw = 2u;
        p.f_table_size = (int)prev_prime_le(d_raw);
    } else {
        p.f_table_size = 2;
    }
    p.f_gcms_width = f_shared_cms_width > 0 ? f_shared_cms_width : 1;
    p.g_gcms_width = g_shared_cms_width > 0 ? g_shared_cms_width : 1;
    return p;
}

/* Adapted: ncols = num_workers (multi-reducer) instead of 1 */
static aggregator_array_config_t make_mapper_config(aggregator_type_t type,
                                                    int num_workers,
                                                    const size_profile_t *profile,
                                                    int gcms_split_by_rid)
{
    aggregator_array_config_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.type        = type;
    cfg.op_mode     = AGGR_OP_REDUCE;
    cfg.nrows       = num_workers;
    cfg.ncols       = num_workers;   /* N×N array */
    cfg.reduce_fn   = reduce_to_one;

    cfg.hm_num_buckets = profile->hm_buckets;
    cfg.hm_max_entries = profile->hm_entries;

    cfg.cms_depth             = CMS_DEPTH_VALUE;
    cfg.cms_width             = profile->cms_width;
    cfg.cms_aging_interval    = CMS_AGING_INTERVAL_VALUE;
    cfg.cms_estimate_interval = CMS_EST_INTERVAL_VALUE;

    cfg.gcms_depth             = F_CMS_DEPTH_VALUE;
    cfg.gcms_width             = gcms_split_by_rid
                               ? profile->g_gcms_width
                               : profile->f_gcms_width;
    cfg.gcms_aging_interval    = F_CMS_AGING_INTERVAL_VALUE;
    cfg.gcms_estimate_interval = F_EST_INTERVAL_VALUE;
    cfg.gcms_split_by_rid      = gcms_split_by_rid;

    switch (type) {
    case AGGR_ARRAY_FIFO:
        cfg.arr_table_size = profile->d_table_size;
        break;
    case AGGR_ARRAY_CMS:
        cfg.arr_table_size = profile->e_table_size;
        break;
    case AGGR_ARRAY_GLOBAL_CMS:
        cfg.arr_table_size = profile->f_table_size;
        break;
    default:
        cfg.arr_table_size = profile->d_table_size;
        break;
    }
    return cfg;
}

static int profile_can_hold_distinct(const size_profile_t *profile, int per_cell_distinct_keys)
{
    return profile->hm_entries   >= per_cell_distinct_keys
        && profile->d_table_size >= per_cell_distinct_keys
        && profile->e_table_size >= per_cell_distinct_keys
        && profile->f_table_size >= per_cell_distinct_keys;
}

static size_t compute_shared_max_budget(int per_cell_distinct_keys,
                                        int shared_cms_width,
                                        double hm_bucket_ratio)
{
    size_t low  = 1;
    size_t high = 1024;
    size_profile_t profile;

    profile = make_size_profile(high, shared_cms_width, shared_cms_width,
                                hm_bucket_ratio);
    while (!profile_can_hold_distinct(&profile, per_cell_distinct_keys)) {
        if (high > (SIZE_MAX / 2u)) {
            fprintf(stderr, "budget search overflow\n");
            exit(1);
        }
        high  *= 2u;
        profile = make_size_profile(high, shared_cms_width, shared_cms_width,
                                    hm_bucket_ratio);
    }

    while (low < high) {
        size_t mid = low + (high - low) / 2u;
        size_profile_t p = make_size_profile(mid, shared_cms_width, shared_cms_width,
                                             hm_bucket_ratio);
        if (profile_can_hold_distinct(&p, per_cell_distinct_keys)) {
            high = mid;
        } else {
            low = mid + 1u;
        }
    }
    return high;
}

static memory_profile_t make_memory_profile(const size_profile_t *profile)
{
    memory_profile_t mem;
    mem.a_per_instance  = HM_MEM_BYTES(profile->hm_buckets, profile->hm_entries);
    mem.bc_per_instance = HM_MEM_BYTES(profile->hm_buckets, profile->hm_entries);
    mem.d_per_instance  = ARR_MEM_BYTES(profile->d_table_size);
    mem.e_per_instance  = ARR_MEM_BYTES(profile->e_table_size)
                        + CMS_MEM_BYTES(CMS_DEPTH_VALUE, profile->cms_width);
    mem.f_per_instance  = SHARED_ARR_MEM_BYTES(profile->f_table_size);
    mem.f_shared_cms    = ATOMIC_CMS_MEM_BYTES(F_CMS_DEPTH_VALUE, profile->f_gcms_width);
    mem.g_shared_cms    = ATOMIC_CMS_MEM_BYTES(F_CMS_DEPTH_VALUE, profile->g_gcms_width);
    return mem;
}

static void log_size_profile(FILE *summary,
                              const char *factor_label,
                              const size_profile_t *profile)
{
    summary_printf(summary,
                   "size factor %s: mapper_budget=%zu B, hm_entries=%d, hm_buckets=%d, "
                   "D_table=%d, E_table=%d, E_cms_width=%d, F_table=%d, "
                   "F_shared_cms_width=%d, G_shared_cms_width=%d\n",
                   factor_label,
                   profile->memory_budget_bytes,
                   profile->hm_entries,
                   profile->hm_buckets,
                   profile->d_table_size,
                   profile->e_table_size,
                   profile->cms_width,
                   profile->f_table_size,
                   profile->f_gcms_width,
                   profile->g_gcms_width);
}

static void log_memory_profile(FILE *summary,
                               const char *factor_label,
                               const size_profile_t *profile,
                               const size_profile_t *a_profile,
                               int num_workers)
{
    memory_profile_t mem   = make_memory_profile(profile);
    memory_profile_t a_mem = make_memory_profile(a_profile);
    int n2 = num_workers * num_workers;

    summary_printf(summary,
                   "  memory factor %s: shared mapper limit=%zu B per cell across B/C/D/E/F/G-table\n",
                   factor_label,
                   profile->memory_budget_bytes);
    summary_printf(summary,
                   "    A: ref per_cell=%zu B, total(%d cells)=%zu B, "
                   "hm_buckets=%d, modeled_entries=%d (fixed scale-1 reference)\n",
                   a_mem.a_per_instance,
                   n2,
                   a_mem.a_per_instance * (size_t)n2,
                   a_profile->hm_buckets,
                   a_profile->hm_entries);
    summary_printf(summary,
                   "    B/C: per_cell=%zu B, total(%d cells)=%zu B, "
                   "hm_buckets=%d, hm_entries=%d\n",
                   mem.bc_per_instance,
                   n2,
                   mem.bc_per_instance * (size_t)n2,
                   profile->hm_buckets,
                   profile->hm_entries);
    summary_printf(summary,
                   "    D: per_cell=%zu B, total(%d cells)=%zu B, table_slots=%d\n",
                   mem.d_per_instance,
                   n2,
                   mem.d_per_instance * (size_t)n2,
                   profile->d_table_size);
    summary_printf(summary,
                   "    E: per_cell=%zu B, total(%d cells)=%zu B, "
                   "table_slots=%d, cms_depth=%d, cms_width=%d\n",
                   mem.e_per_instance,
                   n2,
                   mem.e_per_instance * (size_t)n2,
                   profile->e_table_size,
                   CMS_DEPTH_VALUE,
                   profile->cms_width);
    summary_printf(summary,
                   "    F: per_cell=%zu B, total_table(%d cells)=%zu B, table_slots=%d, "
                   "shared_cms=%zu B (depth=%d, width=%d), grand_total=%zu B\n",
                   mem.f_per_instance,
                   n2,
                   mem.f_per_instance * (size_t)n2,
                   profile->f_table_size,
                   mem.f_shared_cms,
                   F_CMS_DEPTH_VALUE,
                   profile->f_gcms_width,
                   mem.f_per_instance * (size_t)n2 + mem.f_shared_cms);
    summary_printf(summary,
                   "    G: per_cell=%zu B, total_table(%d cells)=%zu B, table_slots=%d, "
                   "shared_cms=%zu B total (depth=%d, total_width=%d, per_rid_width=%d), "
                   "grand_total=%zu B\n",
                   mem.f_per_instance,
                   n2,
                   mem.f_per_instance * (size_t)n2,
                   profile->f_table_size,
                   mem.g_shared_cms,
                   F_CMS_DEPTH_VALUE,
                   profile->g_gcms_width,
                   profile->g_gcms_width / num_workers,
                   mem.f_per_instance * (size_t)n2 + mem.g_shared_cms);
}

/* =========================================================================
 * count_unique — radix-sort based, verbatim from benchmark_sweep.c
 * ========================================================================= */

static size_t count_unique(const kv_pair_t *src, size_t n)
{
    int *keys, *buf, *cnt;
    size_t unique = 0;

    if (n == 0) return 0;

    keys = (int *)malloc(n * sizeof(int));
    buf  = (int *)malloc(n * sizeof(int));
    cnt  = (int *)calloc(65536u, sizeof(int));
    if (!keys || !buf || !cnt) {
        perror("count_unique malloc");
        free(keys); free(buf); free(cnt);
        exit(1);
    }

    for (size_t i = 0; i < n; i++) keys[i] = src[i].key;

    for (size_t i = 0; i < n; i++) cnt[keys[i] & 0xFFFF]++;
    for (int   i = 1; i < 65536; i++) cnt[i] += cnt[i - 1];
    for (int   i = (int)n - 1; i >= 0; i--)
        buf[--cnt[keys[i] & 0xFFFF]] = keys[i];

    memset(cnt, 0, 65536u * sizeof(int));
    for (size_t i = 0; i < n; i++) cnt[(buf[i] >> 16) & 0xFFFF]++;
    for (int   i = 1; i < 65536; i++) cnt[i] += cnt[i - 1];
    for (int   i = (int)n - 1; i >= 0; i--)
        keys[--cnt[(buf[i] >> 16) & 0xFFFF]] = buf[i];

    unique = 1;
    for (size_t i = 1; i < n; i++) {
        if (keys[i] != keys[i - 1]) unique++;
    }

    free(keys); free(buf); free(cnt);
    return unique;
}

/* =========================================================================
 * compute_agg_rate — verbatim from benchmark_sweep.c
 * ========================================================================= */

static double compute_agg_rate(size_t total_entries, size_t ideal_out, size_t actual_out)
{
    if (ideal_out == actual_out) {
        if (total_entries <= ideal_out) return 100.0;
    }
    if (ideal_out > total_entries) return 0.0;

    size_t ideal_comp = total_entries - ideal_out;
    if (ideal_comp == 0) return (actual_out == ideal_out) ? 100.0 : 0.0;

    size_t actual_comp = (actual_out < total_entries) ? (total_entries - actual_out) : 0u;
    double rate = ((double)actual_comp / (double)ideal_comp) * 100.0;
    if (rate < 0.0)   rate = 0.0;
    if (rate > 100.0) rate = 100.0;
    return rate;
}

/* =========================================================================
 * Block sending helpers
 * ========================================================================= */

/*
 * Allocate a pool element, copy n kv pairs into it, push to target reducer queue.
 * If is_fin, also set BLOCK_META_FLAG_FIN on the meta.
 */
static void send_data_block(worker_ctx_t *ctx, int rid,
                            const kv_pair_t *src, int n, bool is_fin)
{
    kv_pair_t *buf = NULL;
    block_metadata_t meta;
    int bid;

    if (n > 0) {
        buf = (kv_pair_t *)mempool_alloc(ctx->block_pool);
        if (!buf) {
            fprintf(stderr, "worker %d: block_pool exhausted\n", ctx->wid);
            exit(1);
        }
        memcpy(buf, src, (size_t)n * sizeof(kv_pair_t));
    }

    bid = block_counter_send_next(&ctx->send_ctrs[rid]);

    memset(&meta, 0, sizeof(meta));
    meta.mid    = ctx->wid;
    meta.rid    = rid;
    meta.bid    = bid;
    meta.num_kv = n;
    meta.size   = (size_t)n * sizeof(kv_pair_t);
    meta.state  = BLOCK_TRANSFERRED;
    meta.flag   = is_fin ? BLOCK_META_FLAG_FIN : 0u;

    ctx->total_sent_kv += (size_t)n;
    tsqueue_push(&ctx->all_recv_queues[rid], buf, &meta);
}

/* Insert buf[0..n-1] into arr[wid][rid]; send any leftover pairs to reducer. */
static void insert_and_forward(worker_ctx_t *ctx, int rid,
                               kv_pair_t *buf, int n)
{
    int leftover = aggregator_array_insert(ctx->arr, ctx->wid, rid, buf, n, 1.0);
    if (leftover > 0) {
        send_data_block(ctx, rid, buf, leftover, false);
    }
}

/* Drain arr[wid][rid] and forward all dump blocks to reducer. */
static void dump_and_forward_all(worker_ctx_t *ctx, int rid,
                                 kv_pair_t *tmp_buf)
{
    for (;;) {
        int dumped = aggregator_array_dump(ctx->arr, ctx->wid, rid,
                                           tmp_buf, DUMP_CHUNK_SIZE);
        if (dumped <= 0) break;
        send_data_block(ctx, rid, tmp_buf, dumped, false);
    }
}

/* Send an empty FIN sentinel block to reducer rid. */
static void send_fin(worker_ctx_t *ctx, int rid)
{
    send_data_block(ctx, rid, NULL, 0, true);
}

/* =========================================================================
 * Reducer block processing — used by both blocking and non-blocking modes
 * Returns 1 if all blocks from this mapper are now received.
 * ========================================================================= */

static int process_reducer_node(worker_ctx_t *ctx, queue_node_t *node)
{
    int mid  = node->meta.mid;
    int done = 0;

    /* Feed kv pairs into unlimited reducer hashmap */
    for (int i = 0; i < node->meta.num_kv; i++) {
        hashmap_aggregator_reduce(ctx->reducer_hm,
                                  node->data[i].key,
                                  node->data[i].val);
    }

    /* FIN: set total block count for this mapper */
    if (node->meta.flag & BLOCK_META_FLAG_FIN) {
        block_counter_recv_set(&ctx->recv_ctrs[mid], node->meta.bid);
    }

    /* Register this block; returns 1 when all blocks from mid are received */
    done = block_counter_recv_register(&ctx->recv_ctrs[mid]);

    if (node->data) {
        mempool_free(ctx->block_pool, node->data);
    }
    free(node);
    return done;
}

/* =========================================================================
 * Blocking-mode worker thread
 * ========================================================================= */

static void run_blocking(worker_ctx_t *ctx)
{
    int nw = ctx->num_workers;
    int bs = ctx->block_size;

    kv_pair_t *partition_buf = (kv_pair_t *)malloc(
        (size_t)nw * (size_t)bs * sizeof(kv_pair_t));
    int *partition_fill = (int *)calloc((size_t)nw, sizeof(int));
    kv_pair_t *dump_buf = (kv_pair_t *)malloc(
        DUMP_CHUNK_SIZE * sizeof(kv_pair_t));

    if (!partition_buf || !partition_fill || !dump_buf) {
        perror("run_blocking malloc");
        exit(1);
    }

    /* ---- Mapper phase: partition + insert + dump ---- */

    pthread_barrier_wait(ctx->barrier);
    ctx->t_start = now_s();

    /* Scan raw data, hash-partition into per-reducer buffers */
    size_t data_pos = 0;
    while (data_pos < ctx->mapper_n) {
        size_t batch = (size_t)bs;
        if (data_pos + batch > ctx->mapper_n) {
            batch = ctx->mapper_n - data_pos;
        }
        for (size_t i = 0; i < batch; i++) {
            kv_pair_t kv = ctx->mapper_data[data_pos + i];
            int rid = (int)((unsigned int)kv.key % (unsigned int)nw);
            partition_buf[rid * bs + partition_fill[rid]] = kv;
            partition_fill[rid]++;
            if (partition_fill[rid] == bs) {
                insert_and_forward(ctx, rid, partition_buf + rid * bs, bs);
                partition_fill[rid] = 0;
            }
        }
        data_pos += batch;
    }

    /* Flush remaining partial partition buffers */
    for (int rid = 0; rid < nw; rid++) {
        if (partition_fill[rid] > 0) {
            insert_and_forward(ctx, rid,
                               partition_buf + rid * bs,
                               partition_fill[rid]);
            partition_fill[rid] = 0;
        }
    }

    ctx->t_mapper_agg_done = now_s();

    /* Dump all aggregator cells and send FIN per reducer */
    for (int rid = 0; rid < nw; rid++) {
        dump_and_forward_all(ctx, rid, dump_buf);
        send_fin(ctx, rid);
    }

    ctx->t_mapper_dump_done = now_s();

    /* ---- Reducer phase: drain recv queue ---- */

    int mappers_done = 0;
    while (mappers_done < nw) {
        queue_node_t *node = tsqueue_pop(&ctx->all_recv_queues[ctx->wid]);
        if (process_reducer_node(ctx, node)) {
            mappers_done++;
        }
    }

    /* Final dump from reducer hashmap to count unique keys */
    kv_pair_t *rbuf = (kv_pair_t *)malloc(
        ((size_t)ctx->reducer_buckets > 0 ? (size_t)ctx->reducer_buckets : 1u)
        * sizeof(kv_pair_t));
    if (!rbuf) {
        perror("reducer buf malloc");
        exit(1);
    }
    size_t unique = 0;
    for (;;) {
        int d = hashmap_aggregator_dump_and_delete(ctx->reducer_hm, rbuf,
                    (size_t)ctx->reducer_buckets > 0 ? (size_t)ctx->reducer_buckets : 1u);
        if (d <= 0) break;
        unique += (size_t)d;
    }
    ctx->final_unique = unique;
    ctx->t_reducer_done = now_s();

    free(partition_buf);
    free(partition_fill);
    free(dump_buf);
    free(rbuf);
}

/* =========================================================================
 * Non-blocking mode — mapper state machine interleaved with reducer
 * ========================================================================= */

typedef struct {
    mapper_phase_t phase;
    size_t data_pos;
    int    flush_rid;
    int    dump_rid;
    int    fin_rid;
} mapper_sm_t;

/*
 * Advance the mapper state machine by one block-sized step.
 * Returns 1 when the mapper is fully done (all FINs sent).
 */
static int do_one_mapper_step(worker_ctx_t *ctx,
                               mapper_sm_t *sm,
                               kv_pair_t *partition_buf,
                               int *partition_fill,
                               kv_pair_t *dump_buf)
{
    int nw = ctx->num_workers;
    int bs = ctx->block_size;

    switch (sm->phase) {

    case MS_PARTITION: {
        if (sm->data_pos >= ctx->mapper_n) {
            sm->phase     = MS_FLUSH;
            sm->flush_rid = 0;
            return 0;
        }
        /* Scan one block-sized batch from raw data */
        size_t batch = (size_t)bs;
        if (sm->data_pos + batch > ctx->mapper_n) {
            batch = ctx->mapper_n - sm->data_pos;
        }
        for (size_t i = 0; i < batch; i++) {
            kv_pair_t kv = ctx->mapper_data[sm->data_pos + i];
            int rid = (int)((unsigned int)kv.key % (unsigned int)nw);
            partition_buf[rid * bs + partition_fill[rid]] = kv;
            partition_fill[rid]++;
            if (partition_fill[rid] == bs) {
                insert_and_forward(ctx, rid, partition_buf + rid * bs, bs);
                partition_fill[rid] = 0;
            }
        }
        sm->data_pos += batch;
        if (sm->data_pos >= ctx->mapper_n) {
            sm->phase     = MS_FLUSH;
            sm->flush_rid = 0;
        }
        return 0;
    }

    case MS_FLUSH: {
        /* Flush one partial partition buffer per step */
        while (sm->flush_rid < nw) {
            if (partition_fill[sm->flush_rid] > 0) {
                insert_and_forward(ctx, sm->flush_rid,
                                   partition_buf + sm->flush_rid * bs,
                                   partition_fill[sm->flush_rid]);
                partition_fill[sm->flush_rid] = 0;
                sm->flush_rid++;
                return 0;   /* yield after one flush */
            }
            sm->flush_rid++;
        }
        ctx->t_mapper_agg_done = now_s();
        sm->phase    = MS_DUMP;
        sm->dump_rid = 0;
        return 0;
    }

    case MS_DUMP: {
        if (sm->dump_rid >= nw) {
            sm->phase   = MS_FINS;
            sm->fin_rid = 0;
            return 0;
        }
        /* Dump one chunk from current rid */
        int dumped = aggregator_array_dump(ctx->arr, ctx->wid, sm->dump_rid,
                                           dump_buf, DUMP_CHUNK_SIZE);
        if (dumped > 0) {
            send_data_block(ctx, sm->dump_rid, dump_buf, dumped, false);
        } else {
            /* Cell empty; advance to next reducer */
            sm->dump_rid++;
        }
        return 0;
    }

    case MS_FINS: {
        if (sm->fin_rid >= nw) {
            ctx->t_mapper_dump_done = now_s();
            sm->phase = MS_DONE;
            return 1;
        }
        send_fin(ctx, sm->fin_rid);
        sm->fin_rid++;
        return (sm->fin_rid >= nw);  /* 1 when last FIN sent */
    }

    case MS_DONE:
    default:
        return 1;
    }
}

static void run_nonblocking(worker_ctx_t *ctx)
{
    int nw = ctx->num_workers;
    int bs = ctx->block_size;

    kv_pair_t *partition_buf = (kv_pair_t *)malloc(
        (size_t)nw * (size_t)bs * sizeof(kv_pair_t));
    int *partition_fill = (int *)calloc((size_t)nw, sizeof(int));
    kv_pair_t *dump_buf = (kv_pair_t *)malloc(
        DUMP_CHUNK_SIZE * sizeof(kv_pair_t));

    if (!partition_buf || !partition_fill || !dump_buf) {
        perror("run_nonblocking malloc");
        exit(1);
    }

    mapper_sm_t sm;
    memset(&sm, 0, sizeof(sm));
    sm.phase = MS_PARTITION;

    /* Pre-set timing stamps for later phases in case they're never explicitly set */
    ctx->t_mapper_agg_done  = 0.0;
    ctx->t_mapper_dump_done = 0.0;

    pthread_barrier_wait(ctx->barrier);
    ctx->t_start = now_s();

    int mapper_done    = 0;
    int mappers_done   = 0;  /* reducer: how many mapper streams fully received */

    while (!mapper_done || mappers_done < nw) {

        /* Mapper step */
        if (!mapper_done) {
            mapper_done = do_one_mapper_step(ctx, &sm,
                                             partition_buf, partition_fill,
                                             dump_buf);
        }

        /* Reducer step */
        if (mappers_done < nw) {
            queue_node_t *node;
            if (!mapper_done) {
                node = tsqueue_try_pop(&ctx->all_recv_queues[ctx->wid]);
            } else {
                node = tsqueue_pop(&ctx->all_recv_queues[ctx->wid]);
            }
            if (node) {
                if (process_reducer_node(ctx, node)) {
                    mappers_done++;
                }
            }
        }
    }

    /* Ensure agg/dump timestamps are set even if mapping was trivially fast */
    if (ctx->t_mapper_agg_done  < ctx->t_start) ctx->t_mapper_agg_done  = ctx->t_start;
    if (ctx->t_mapper_dump_done < ctx->t_mapper_agg_done) ctx->t_mapper_dump_done = ctx->t_mapper_agg_done;

    /* Final dump from reducer hashmap */
    kv_pair_t *rbuf = (kv_pair_t *)malloc(
        ((size_t)ctx->reducer_buckets > 0 ? (size_t)ctx->reducer_buckets : 1u)
        * sizeof(kv_pair_t));
    if (!rbuf) {
        perror("reducer buf malloc");
        exit(1);
    }
    size_t unique = 0;
    for (;;) {
        int d = hashmap_aggregator_dump_and_delete(ctx->reducer_hm, rbuf,
                    (size_t)ctx->reducer_buckets > 0 ? (size_t)ctx->reducer_buckets : 1u);
        if (d <= 0) break;
        unique += (size_t)d;
    }
    ctx->final_unique   = unique;
    ctx->t_reducer_done = now_s();

    free(partition_buf);
    free(partition_fill);
    free(dump_buf);
    free(rbuf);
}

/* =========================================================================
 * Worker thread entry point
 * ========================================================================= */

static void *worker_thread_main(void *arg)
{
    worker_ctx_t *ctx = (worker_ctx_t *)arg;
    pin_thread_to_core(ctx->wid);

    if (ctx->schedule_mode == SCHED_BLOCKING) {
        run_blocking(ctx);
    } else {
        run_nonblocking(ctx);
    }
    return NULL;
}

/* =========================================================================
 * Single baseline run
 * ========================================================================= */

static metric_row_t run_single_baseline_mr(const kv_pair_t *data,
                                            size_t total_entries,
                                            int num_workers,
                                            int block_size,
                                            int schedule_mode,
                                            const aggregator_array_config_t *cfg,
                                            int reducer_buckets)
{
    aggregator_array_t     *arr    = NULL;
    tsqueue_t              *queues = NULL;
    mempool_t              *pool   = NULL;
    hashmap_aggregator_t  **red_hm = NULL;
    block_counter_send_t   *send_ctrs = NULL;
    block_counter_recv_t   *recv_ctrs = NULL;
    worker_ctx_t           *ctxs   = NULL;
    pthread_t              *tids   = NULL;
    pthread_barrier_t       barrier;
    void                   *pool_buf = NULL;
    metric_row_t            row;

    memset(&row, 0, sizeof(row));

    int nw = num_workers;

    /* --- Aggregator array [nw × nw] --- */
    arr = aggregator_array_init(cfg);
    if (!arr) {
        fprintf(stderr, "aggregator_array_init failed\n");
        exit(1);
    }

    /* --- Per-worker recv queues --- */
    queues = (tsqueue_t *)malloc((size_t)nw * sizeof(tsqueue_t));
    if (!queues) {
        perror("queues malloc");
        exit(1);
    }
    for (int i = 0; i < nw; i++) tsqueue_init(&queues[i]);

    /* --- Global block mempool ---
     * Element size = max(block_size, DUMP_CHUNK_SIZE) kv pairs.
     * Capacity must cover all blocks in flight simultaneously.  In blocking
     * mode all mapper blocks queue up before any reducer runs, so we need
     * ceil(total_entries / pool_ele_kv) slots plus headroom for dump blocks.
     */
    int pool_ele_kv  = (block_size > DUMP_CHUNK_SIZE) ? block_size : DUMP_CHUNK_SIZE;
    size_t ele_size  = (size_t)pool_ele_kv * sizeof(kv_pair_t);
    /* Each bypass block consumes one pool slot of block_size kv pairs.
     * Pool must hold all in-flight blocks (worst case: all bypass queued
     * before reducer starts in blocking mode).
     * Upper bound: total_entries/block_size bypass blocks + headroom for dumps. */
    size_t pool_cap  = (total_entries / (size_t)block_size + 2)
                     + (size_t)nw * (size_t)nw * (size_t)BLOCK_POOL_SLOTS_PER_CELL;
    size_t pool_size = pool_cap * ele_size;

    pool = mempool_create_by_size(&pool_buf, pool_size, ele_size);
    if (!pool) {
        fprintf(stderr, "mempool_create_by_size failed\n");
        exit(1);
    }

    /* --- Per-worker reducer hashmaps (unlimited) --- */
    red_hm = (hashmap_aggregator_t **)calloc((size_t)nw, sizeof(hashmap_aggregator_t *));
    if (!red_hm) {
        perror("red_hm calloc");
        exit(1);
    }
    for (int i = 0; i < nw; i++) {
        red_hm[i] = hashmap_aggregator_init(reducer_buckets, 0, reduce_to_one);
        if (!red_hm[i]) {
            fprintf(stderr, "hashmap_aggregator_init failed for worker %d\n", i);
            exit(1);
        }
    }

    /* --- Block counters: send_ctrs[nw * nw], recv_ctrs[nw * nw]
     *  Indexed as [mid * nw + rid] for send, [mid * nw + wid-as-rid] for recv.
     *  Each worker owns recv_ctrs[wid * nw + 0..nw-1] (keyed by mid).
     */
    send_ctrs = (block_counter_send_t *)calloc(
        (size_t)nw * (size_t)nw, sizeof(block_counter_send_t));
    recv_ctrs = (block_counter_recv_t *)calloc(
        (size_t)nw * (size_t)nw, sizeof(block_counter_recv_t));
    if (!send_ctrs || !recv_ctrs) {
        perror("counter calloc");
        exit(1);
    }
    for (int i = 0; i < nw * nw; i++) {
        block_counter_send_init(&send_ctrs[i]);
        block_counter_recv_init(&recv_ctrs[i]);
    }

    /* --- Worker contexts --- */
    ctxs = (worker_ctx_t *)calloc((size_t)nw, sizeof(worker_ctx_t));
    tids = (pthread_t *)malloc((size_t)nw * sizeof(pthread_t));
    if (!ctxs || !tids) {
        perror("ctxs/tids malloc");
        exit(1);
    }

    size_t chunk = total_entries / (size_t)nw;
    pthread_barrier_init(&barrier, NULL, (unsigned int)nw);

    for (int i = 0; i < nw; i++) {
        ctxs[i].wid             = i;
        ctxs[i].num_workers     = nw;
        ctxs[i].schedule_mode   = schedule_mode;
        ctxs[i].block_size      = block_size;
        ctxs[i].mapper_data     = data + (size_t)i * chunk;
        ctxs[i].mapper_n        = (i == nw - 1)
                                  ? total_entries - (size_t)i * chunk
                                  : chunk;
        ctxs[i].arr             = arr;
        ctxs[i].all_recv_queues = queues;
        /* send_ctrs for this mapper: send_ctrs[i * nw + rid] */
        ctxs[i].send_ctrs       = &send_ctrs[i * nw];
        /* recv_ctrs for this reducer: recv_ctrs[mid * nw + i] accessed as [mid] */
        /* We pass a stride-nw view — use a helper array of pointers instead */
        /* Simpler: pass full array + wid; worker accesses recv_ctrs[mid * nw + wid] */
        ctxs[i].recv_ctrs       = &recv_ctrs[i];   /* base; step = nw below */
        ctxs[i].block_pool      = pool;
        ctxs[i].pool_ele_kv     = pool_ele_kv;
        ctxs[i].reducer_hm      = red_hm[i];
        ctxs[i].reducer_buckets = reducer_buckets;
        ctxs[i].barrier         = &barrier;
    }

    /*
     * recv_ctrs layout: recv_ctrs[mid * nw + rid].
     * Worker rid needs counters for mid = 0..nw-1.
     * Pass a strided view: worker ctx gets pointer to recv_ctrs[0 * nw + rid]
     * and accesses [mid * nw] offsets — but that requires the worker to know nw.
     * Simplest fix: re-pack recv_ctrs so worker rid gets recv_ctrs[rid * nw],
     * and counter for mid is recv_ctrs[rid * nw + mid].
     * That means indexing from mapper side is recv_ctrs[rid * nw + mid].
     * (Different from send_ctrs which is [mid * nw + rid].)
     * Update ctx->recv_ctrs accordingly:
     */
    for (int i = 0; i < nw; i++) {
        ctxs[i].recv_ctrs = &recv_ctrs[i * nw];  /* recv_ctrs[i*nw + mid] */
    }
    /*
     * But send_ctrs sends to reducer rid, so from mapper mid:
     *   send_ctrs[mid * nw + rid]   — that's ctx->send_ctrs[rid] ✓
     * From reducer rid, counting blocks from mapper mid:
     *   recv_ctrs[rid * nw + mid]   — that's ctx->recv_ctrs[mid] ✓
     *
     * The mapper needs to know which recv_ctrs to "mirror" for the FIN ack
     * detection, but actually the FIN flow only involves the reducer calling
     * recv_set + recv_register on ITS OWN recv_ctrs.  The mapper just sends
     * blocks with FIN flag; the reducer detects completion.  ✓
     */

    /* Launch worker threads */
    for (int i = 0; i < nw; i++) {
        if (pthread_create(&tids[i], NULL, worker_thread_main, &ctxs[i]) != 0) {
            perror("pthread_create");
            exit(1);
        }
    }

    for (int i = 0; i < nw; i++) pthread_join(tids[i], NULL);

    /* Aggregate metrics */
    double t_start_min  = DBL_MAX;
    double t_agg_max    = -DBL_MAX;
    double t_dump_max   = -DBL_MAX;
    double t_end_max    = -DBL_MAX;
    size_t total_sent   = 0;
    size_t total_unique = 0;

    for (int i = 0; i < nw; i++) {
        if (ctxs[i].t_start         < t_start_min) t_start_min = ctxs[i].t_start;
        if (ctxs[i].t_mapper_agg_done  > t_agg_max)  t_agg_max   = ctxs[i].t_mapper_agg_done;
        if (ctxs[i].t_mapper_dump_done > t_dump_max)  t_dump_max  = ctxs[i].t_mapper_dump_done;
        if (ctxs[i].t_reducer_done  > t_end_max)   t_end_max   = ctxs[i].t_reducer_done;
        total_sent   += ctxs[i].total_sent_kv;
        total_unique += ctxs[i].final_unique;
    }

    double agg_time  = (t_start_min < DBL_MAX && t_agg_max  > -DBL_MAX) ? (t_agg_max  - t_start_min) : 0.0;
    double dump_time = (t_agg_max   > -DBL_MAX && t_dump_max > -DBL_MAX) ? (t_dump_max - t_agg_max)   : 0.0;
    double red_time  = (t_dump_max  > -DBL_MAX && t_end_max  > -DBL_MAX) ? (t_end_max  - t_dump_max)  : 0.0;

    if (agg_time  < 0.0) agg_time  = 0.0;
    if (dump_time < 0.0) dump_time = 0.0;
    if (red_time  < 0.0) red_time  = 0.0;

    double out_bytes      = (double)total_sent * (double)sizeof(kv_pair_t);
    row.net_io_time       = out_bytes / (NETWORK_LINK_GBPS * 1e9);
    row.agg_time          = agg_time;
    row.dump_time         = dump_time;
    row.reduce_time       = red_time;
    row.out_len           = total_sent;
    row.final_unique      = total_unique;
    row.jct               = agg_time + dump_time
#if ENABLE_NETWORK_PENALTY
        + row.net_io_time
#endif
        + red_time;

    /* Cleanup */
    aggregator_array_destroy(&arr);
    for (int i = 0; i < nw; i++) {
        tsqueue_destroy(&queues[i]);
        hashmap_aggregator_destroy(red_hm[i]);
    }
    for (int i = 0; i < nw * nw; i++) {
        block_counter_send_destroy(&send_ctrs[i]);
        block_counter_recv_destroy(&recv_ctrs[i]);
    }
    mempool_destroy_and_free(pool);
    pthread_barrier_destroy(&barrier);

    free(queues);
    free(red_hm);
    free(send_ctrs);
    free(recv_ctrs);
    free(ctxs);
    free(tids);

    return row;
}

/* =========================================================================
 * Per-distribution sweep — mirrors run_distribution() in benchmark_sweep.c
 * ========================================================================= */

static void run_distribution_mr(FILE *summary,
                                 const char *distro_label,
                                 kv_pair_t *data,
                                 size_t total_entries,
                                 size_t generated_distinct,
                                 size_t actual_unique,
                                 int num_workers,
                                 int block_size,
                                 int schedule_mode,
                                 int reducer_buckets,
                                 const size_profile_t *a_profile,
                                 int factor_count,
                                 const int *denominators,
                                 const size_profile_t *profiles,
                                 double aggrate_csv[][BASELINE_COUNT],
                                 double jct_csv[][BASELINE_COUNT])
{
    const char *sched_label = (schedule_mode == SCHED_BLOCKING) ? "blocking" : "nonblocking";
    char factor_label[32];

    summary_printf(summary,
                   "distribution=%s, generated_distinct=%zu, actual_global_unique=%zu\n",
                   distro_label, generated_distinct, actual_unique);
    summary_printf(summary,
                   "running baseline A once for distribution=%s with reference mapper profile "
                   "(budget=%zu B, hm_buckets=%d, hm_entries=%d)\n",
                   distro_label,
                   a_profile->memory_budget_bytes,
                   a_profile->hm_buckets,
                   a_profile->hm_entries);

    aggregator_array_config_t cfg_a = make_mapper_config(
        AGGR_HASHMAP_UNLIMITED, num_workers, a_profile, 0);
    metric_row_t baseline_a = run_single_baseline_mr(
        data, total_entries, num_workers, block_size, schedule_mode, &cfg_a, reducer_buckets);
    baseline_a.agg_rate = 100.0;
    size_t ideal_out    = baseline_a.out_len;

    summary_printf(summary,
                   "result distribution=%s baseline=A schedule=%s agg_time=%.6f dump_time=%.6f "
                   "reduce_time=%.6f net_io_time=%.6f jct=%.6f out_len=%zu "
                   "final_unique=%zu agg_rate=%.2f\n",
                   distro_label, sched_label,
                   baseline_a.agg_time, baseline_a.dump_time,
                   baseline_a.reduce_time, baseline_a.net_io_time, baseline_a.jct,
                   baseline_a.out_len, baseline_a.final_unique, baseline_a.agg_rate);

    for (int f = 0; f < factor_count; f++) {
        aggrate_csv[f][0] = baseline_a.agg_rate;
        jct_csv[f][0]     = baseline_a.jct;
    }

    static const baseline_spec_t baseline_specs[BASELINE_COUNT] = {
        {AGGR_HASHMAP_UNLIMITED, 0},
        {AGGR_HASHMAP_STABLE, 0},
        {AGGR_HASHMAP_FLUSH, 0},
        {AGGR_ARRAY_FIFO, 0},
        {AGGR_ARRAY_CMS, 0},
        {AGGR_ARRAY_GLOBAL_CMS, 0},
        {AGGR_ARRAY_GLOBAL_CMS, 1}
    };

    for (int f = 0; f < factor_count; f++) {
        memory_profile_t mem = make_memory_profile(&profiles[f]);
        format_factor_label(denominators[f], factor_label, sizeof(factor_label));

        summary_printf(summary,
                       "distribution=%s factor=%s schedule=%s run context: "
                       "mapper_limit=%zu B per cell (%d×%d cells)\n",
                       distro_label, factor_label, sched_label,
                       profiles[f].memory_budget_bytes,
                       num_workers, num_workers);
        log_memory_profile(summary, factor_label, &profiles[f], a_profile, num_workers);

        for (int b = 1; b < BASELINE_COUNT; b++) {
            aggregator_array_config_t cfg =
                make_mapper_config(baseline_specs[b].type, num_workers,
                                   &profiles[f], baseline_specs[b].gcms_split_by_rid);

            switch (b) {
            case 1: case 2:
                summary_printf(summary,
                               "running distribution=%s factor=%s baseline=%s schedule=%s "
                               "(per_cell=%zu B, hm_buckets=%d, hm_entries=%d)\n",
                               distro_label, factor_label, g_baseline_labels[b], sched_label,
                               mem.bc_per_instance,
                               profiles[f].hm_buckets, profiles[f].hm_entries);
                break;
            case 3:
                summary_printf(summary,
                               "running distribution=%s factor=%s baseline=%s schedule=%s "
                               "(per_cell=%zu B, table_slots=%d)\n",
                               distro_label, factor_label, g_baseline_labels[b], sched_label,
                               mem.d_per_instance, profiles[f].d_table_size);
                break;
            case 4:
                summary_printf(summary,
                               "running distribution=%s factor=%s baseline=%s schedule=%s "
                               "(per_cell=%zu B, table_slots=%d, cms_depth=%d, cms_width=%d)\n",
                               distro_label, factor_label, g_baseline_labels[b], sched_label,
                               mem.e_per_instance,
                               profiles[f].e_table_size, CMS_DEPTH_VALUE, profiles[f].cms_width);
                break;
            case 5:
                summary_printf(summary,
                               "running distribution=%s factor=%s baseline=%s schedule=%s "
                               "(per_cell=%zu B, table_slots=%d, shared_cms=%zu B, "
                               "depth=%d, width=%d)\n",
                               distro_label, factor_label, g_baseline_labels[b], sched_label,
                               mem.f_per_instance, profiles[f].f_table_size,
                               mem.f_shared_cms, F_CMS_DEPTH_VALUE, profiles[f].f_gcms_width);
                break;
            case 6:
                summary_printf(summary,
                               "running distribution=%s factor=%s baseline=%s schedule=%s "
                               "(per_cell=%zu B, table_slots=%d, shared_cms=%zu B total, "
                               "depth=%d, total_width=%d, per_rid_width=%d)\n",
                               distro_label, factor_label, g_baseline_labels[b], sched_label,
                               mem.f_per_instance, profiles[f].f_table_size,
                               mem.g_shared_cms, F_CMS_DEPTH_VALUE,
                               profiles[f].g_gcms_width,
                               profiles[f].g_gcms_width / num_workers);
                break;
            default:
                break;
            }

            metric_row_t row = run_single_baseline_mr(
                data, total_entries, num_workers, block_size, schedule_mode, &cfg, reducer_buckets);
            row.agg_rate = compute_agg_rate(total_entries, ideal_out, row.out_len);

            aggrate_csv[f][b] = row.agg_rate;
            jct_csv[f][b]     = row.jct;

            summary_printf(summary,
                           "result distribution=%s factor=%s baseline=%s schedule=%s "
                           "agg_time=%.6f dump_time=%.6f reduce_time=%.6f net_io_time=%.6f "
                           "jct=%.6f out_len=%zu final_unique=%zu agg_rate=%.2f\n",
                           distro_label, factor_label, g_baseline_labels[b], sched_label,
                           row.agg_time, row.dump_time, row.reduce_time, row.net_io_time,
                           row.jct, row.out_len, row.final_unique, row.agg_rate);
        }
    }
}

/* =========================================================================
 * Settings log
 * ========================================================================= */

static void log_settings_mr(FILE *summary,
                              size_t total_entries,
                              int distinct_keys,
                              int num_workers,
                              int max_partition_distinct,
                              int block_size,
                              int schedule_mode,
                              int factor_count,
                              const int *denominators,
                              const size_profile_t *profiles,
                              const size_profile_t *max_profile)
{
    const char *sched_label = (schedule_mode == SCHED_BLOCKING) ? "blocking" : "nonblocking";
    char factor_label[32];

    summary_printf(summary, "Benchmark sweep (multi-reducer) settings\n");
    summary_printf(summary, "  total_entries=%zu\n",   total_entries);
    summary_printf(summary, "  distinct_keys=%d\n",    distinct_keys);
    summary_printf(summary, "  num_workers=%d (each worker = one mapper + one reducer)\n", num_workers);
    summary_printf(summary, "  block_size=%d kv pairs\n", block_size);
    summary_printf(summary, "  schedule_mode=%s\n",    sched_label);
    summary_printf(summary, "  partitioner=rid = key %% %d\n", num_workers);
    summary_printf(summary,
                   "  scale-1 per-cell distinct bound=%d keys (max reducer partition in key universe)\n",
                   max_partition_distinct);
    summary_printf(summary, "  reducer baseline=unlimited hashmap (same as benchmark_sweep.c)\n");
    summary_printf(summary, "  distributions=uniform, zipf(alpha=%.1f)\n", ZIPF_ALPHA_VALUE);
    summary_printf(summary, "  auto_cms_ratio=%.3f\n", (double)AUTO_CMS_RATIO);
    summary_printf(summary, "  mapper_hm_bucket_ratio=%.3f\n",
                   sanitize_hm_bucket_ratio(MAPPER_HM_BUCKET_RATIO));
    summary_printf(summary, "  reducer_hm_bucket_ratio=%.3f\n",
                   sanitize_hm_bucket_ratio(REDUCER_HM_BUCKET_RATIO));
    summary_printf(summary, "  reducer_hm_buckets=%d (derived from scale-1 hm_entries=%d)\n",
                   hm_bucket_count_for_entries(max_profile->hm_entries, REDUCER_HM_BUCKET_RATIO),
                   max_profile->hm_entries);
    summary_printf(summary, "  network_penalty=%s  link=%.2f Gbps\n",
                   ENABLE_NETWORK_PENALTY ? "ON" : "OFF",
                   (double)NETWORK_LINK_GBPS);
    summary_printf(summary, "  configured test range=1/%d to 1/%d\n",
                   TEST_RANGE_START_DENOMINATOR, TEST_RANGE_END_DENOMINATOR);
    log_factor_order(summary, denominators, factor_count);
    summary_printf(summary,
                   "  aggregator array shape: [%d mappers × %d reducers] = %d cells per baseline\n",
                   num_workers, num_workers, num_workers * num_workers);
    summary_printf(summary,
                   "  bounded baselines B/C/D/E/F/G share the same per-cell memory limit at each size factor.\n");
    summary_printf(summary,
                   "  baseline F's shared CMS is budgeted separately and kept fixed across size factors.\n");
    summary_printf(summary,
                   "  baseline G splits its shared CMS evenly into one sketch per rid; "
                   "that total CMS budget is also fixed across size factors.\n");
    summary_printf(summary,
                   "  baseline A is a fixed reference mapper configuration using the scale-1 profile "
                   "and is computed once per distribution, then replicated across CSV rows.\n");
    summary_printf(summary,
                   "  scale 1 maximum fair memory limit=%zu B per cell\n",
                   max_profile->memory_budget_bytes);
    summary_printf(summary,
                   "  scale 1 actual structures: hm_entries=%d, hm_buckets=%d, D_table=%d, "
                   "E_table=%d, E_cms_width=%d, F_table=%d, F_shared_cms_width=%d, "
                   "G_shared_cms_width=%d (per_rid=%d)\n",
                   max_profile->hm_entries,
                   max_profile->hm_buckets,
                   max_profile->d_table_size,
                   max_profile->e_table_size,
                   max_profile->cms_width,
                   max_profile->f_table_size,
                   max_profile->f_gcms_width,
                   max_profile->g_gcms_width,
                   max_profile->g_gcms_width / num_workers);
    for (int i = 0; i < factor_count; i++) {
        format_factor_label(denominators[i], factor_label, sizeof(factor_label));
        log_size_profile(summary, factor_label, &profiles[i]);
        log_memory_profile(summary, factor_label, &profiles[i], max_profile, num_workers);
    }
}

/* =========================================================================
 * CSV output — verbatim from benchmark_sweep.c
 * ========================================================================= */

static void write_metric_csv(const char *path,
                              int factor_count,
                              const int *denominators,
                              const double matrix[][BASELINE_COUNT])
{
    FILE *fp = fopen(path, "w");
    char factor_label[32];

    if (!fp) {
        perror(path);
        exit(1);
    }

    fprintf(fp, "SizeFactor");
    for (int b = 0; b < BASELINE_COUNT; b++) {
        fprintf(fp, ",%s", g_baseline_labels[b]);
    }
    fputc('\n', fp);

    for (int f = 0; f < factor_count; f++) {
        format_factor_label(denominators[f], factor_label, sizeof(factor_label));
        fprintf(fp, "%s", factor_label);
        for (int b = 0; b < BASELINE_COUNT; b++) {
            fprintf(fp, ",%.6f", matrix[f][b]);
        }
        fputc('\n', fp);
    }
    fclose(fp);
}

static void ensure_results_dir(void)
{
    if (mkdir("results", 0777) != 0 && errno != EEXIST) {
        perror("mkdir results");
        exit(1);
    }
}

/* =========================================================================
 * main
 * ========================================================================= */

static void usage(const char *prog)
{
    fprintf(stderr,
            "Usage: %s [total_entries distinct_keys num_workers block_size schedule_mode]\n"
            "  schedule_mode: 0=blocking (default), 1=nonblocking\n"
            "Defaults: %llu %d %d %d %d\n",
            prog,
            (unsigned long long)DEFAULT_TOTAL_ENTRIES,
            DEFAULT_DISTINCT_KEYS,
            DEFAULT_NUM_WORKERS,
            DEFAULT_BLOCK_SIZE,
            DEFAULT_SCHEDULE_MODE);
}

int main(int argc, char **argv)
{
    size_t total_entries = DEFAULT_TOTAL_ENTRIES;
    int distinct_keys    = DEFAULT_DISTINCT_KEYS;
    int num_workers      = DEFAULT_NUM_WORKERS;
    int block_size       = DEFAULT_BLOCK_SIZE;
    int schedule_mode    = DEFAULT_SCHEDULE_MODE;
    int used_defaults    = 1;

    if (argc != 1 && argc != 6) {
        usage(argv[0]);
        return 1;
    }

    if (argc == 6) {
        char *end = NULL;

        unsigned long long parsed_total = strtoull(argv[1], &end, 10);
        if (!end || *end != '\0' || parsed_total == 0u) {
            fprintf(stderr, "invalid total_entries: %s\n", argv[1]);
            return 1;
        }
        distinct_keys = (int)strtol(argv[2], &end, 10);
        if (!end || *end != '\0' || distinct_keys <= 0) {
            fprintf(stderr, "invalid distinct_keys: %s\n", argv[2]);
            return 1;
        }
        num_workers = (int)strtol(argv[3], &end, 10);
        if (!end || *end != '\0' || num_workers <= 0) {
            fprintf(stderr, "invalid num_workers: %s\n", argv[3]);
            return 1;
        }
        block_size = (int)strtol(argv[4], &end, 10);
        if (!end || *end != '\0' || block_size <= 0) {
            fprintf(stderr, "invalid block_size: %s\n", argv[4]);
            return 1;
        }
        schedule_mode = (int)strtol(argv[5], &end, 10);
        if (!end || *end != '\0' || (schedule_mode != 0 && schedule_mode != 1)) {
            fprintf(stderr, "invalid schedule_mode (must be 0 or 1): %s\n", argv[5]);
            return 1;
        }

        total_entries = (size_t)parsed_total;
        used_defaults = 0;
    }

    ensure_results_dir();

    char path[PATH_MAX];
    snprintf(path, sizeof(path), "results/summary_mr.log");
    FILE *summary = fopen(path, "w");
    if (!summary) {
        perror(path);
        return 1;
    }

    if (used_defaults) {
        summary_printf(summary,
                       "No CLI arguments supplied. Running with defaults: "
                       "total_entries=%zu, distinct_keys=%d, num_workers=%d, "
                       "block_size=%d, schedule_mode=%d\n",
                       total_entries, distinct_keys, num_workers,
                       block_size, schedule_mode);
    }

    summary_printf(summary, "generating key pool with seed=42\n");
    srand(42);
    int *key_pool = generate_key_pool(distinct_keys);
    if (!key_pool) {
        fprintf(stderr, "generate_key_pool failed\n");
        fclose(summary);
        return 1;
    }

    int max_partition_distinct = compute_max_partition_distinct(
        key_pool, distinct_keys, num_workers);
    int f_shared_cms_width = distinct_keys;
    int g_shared_cms_width = max_partition_distinct * num_workers;
    size_t max_budget_bytes = compute_shared_max_budget(
        max_partition_distinct, f_shared_cms_width, MAPPER_HM_BUCKET_RATIO);
    size_profile_t max_profile = make_size_profile(
        max_budget_bytes, f_shared_cms_width, g_shared_cms_width,
        MAPPER_HM_BUCKET_RATIO);

    int denominators[MAX_SWEEP_FACTORS];
    int factor_count = build_sweep_denominators(denominators);

    size_profile_t profiles[factor_count];
    for (int i = 0; i < factor_count; i++) {
        profiles[i] = make_size_profile(
            factor_budget(max_budget_bytes, denominators[i]),
            f_shared_cms_width,
            g_shared_cms_width,
            MAPPER_HM_BUCKET_RATIO);
    }

    int reducer_buckets = hm_bucket_count_for_entries(
        max_profile.hm_entries, REDUCER_HM_BUCKET_RATIO);

    double aggrate_csv[DISTRO_COUNT][factor_count][BASELINE_COUNT];
    double jct_csv[DISTRO_COUNT][factor_count][BASELINE_COUNT];
    memset(aggrate_csv, 0, sizeof(aggrate_csv));
    memset(jct_csv,     0, sizeof(jct_csv));

    log_settings_mr(summary, total_entries, distinct_keys, num_workers,
                    max_partition_distinct, block_size, schedule_mode,
                    factor_count, denominators, profiles, &max_profile);

    kv_pair_t *uniform_data = (kv_pair_t *)malloc(total_entries * sizeof(kv_pair_t));
    kv_pair_t *zipf_data    = (kv_pair_t *)malloc(total_entries * sizeof(kv_pair_t));
    if (!uniform_data || !zipf_data) {
        perror("data malloc");
        free(key_pool);
        free(uniform_data);
        free(zipf_data);
        fclose(summary);
        return 1;
    }

    summary_printf(summary, "generating uniform data with seed=43\n");
    srand(43);
    size_t generated_uniform_distinct = (size_t)generate_uniform_kv_pairs(
        uniform_data, (int)total_entries, distinct_keys, key_pool, UNIFORM_MODE_VALUE);

    summary_printf(summary, "generating zipf data with seed=44\n");
    srand(44);
    size_t generated_zipf_distinct = (size_t)generate_zipf_kv_pairs(
        zipf_data, (int)total_entries, distinct_keys,
        ZIPF_ALPHA_VALUE, ZIPF_ORDER_MODE_VALUE, key_pool);

    summary_printf(summary, "counting actual global unique keys for uniform\n");
    size_t uniform_unique = count_unique(uniform_data, total_entries);
    summary_printf(summary, "counting actual global unique keys for zipf\n");
    size_t zipf_unique = count_unique(zipf_data, total_entries);

    run_distribution_mr(summary, g_distro_labels[0],
                        uniform_data, total_entries,
                        generated_uniform_distinct, uniform_unique,
                        num_workers, block_size, schedule_mode,
                        reducer_buckets, &max_profile,
                        factor_count, denominators, profiles,
                        aggrate_csv[0], jct_csv[0]);

    run_distribution_mr(summary, g_distro_labels[1],
                        zipf_data, total_entries,
                        generated_zipf_distinct, zipf_unique,
                        num_workers, block_size, schedule_mode,
                        reducer_buckets, &max_profile,
                        factor_count, denominators, profiles,
                        aggrate_csv[1], jct_csv[1]);

    for (int d = 0; d < DISTRO_COUNT; d++) {
        snprintf(path, sizeof(path), "results/%s-AggrRate-mr.csv", g_distro_labels[d]);
        write_metric_csv(path, factor_count, denominators, aggrate_csv[d]);
        summary_printf(summary, "wrote %s\n", path);

        snprintf(path, sizeof(path), "results/%s-JCT-mr.csv", g_distro_labels[d]);
        write_metric_csv(path, factor_count, denominators, jct_csv[d]);
        summary_printf(summary, "wrote %s\n", path);
    }

    summary_printf(summary, "all results written under aggregator/results\n");

    free(key_pool);
    free(uniform_data);
    free(zipf_data);
    fclose(summary);
    return 0;
}
