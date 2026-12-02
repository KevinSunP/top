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

#define DEFAULT_TOTAL_ENTRIES   15625000ULL
#define DEFAULT_DISTINCT_KEYS   524288
#define DEFAULT_MAPPER_THREADS  8

#define ZIPF_ALPHA_VALUE        1.0
#define UNIFORM_MODE_VALUE      0
#define ZIPF_ORDER_MODE_VALUE   0

#define CMS_DEPTH_VALUE         2
#define CMS_EST_INTERVAL_VALUE  10
#define CMS_AGING_INTERVAL_VALUE 0
#define F_CMS_DEPTH_VALUE       2
#define F_EST_INTERVAL_VALUE    10
#define F_CMS_AGING_INTERVAL_VALUE 0

#ifndef AUTO_CMS_RATIO
#define AUTO_CMS_RATIO          0.2
#endif

#ifndef MAPPER_HM_BUCKET_RATIO
#define MAPPER_HM_BUCKET_RATIO  2.0  /* previous default: 2 buckets/entry (~0.5 load factor) */
#endif

#ifndef REDUCER_HM_BUCKET_RATIO
#define REDUCER_HM_BUCKET_RATIO 2.0  /* previous default: same scale-1 ratio as mapper hashmaps */
#endif

#ifndef ENABLE_NETWORK_PENALTY
#define ENABLE_NETWORK_PENALTY  1
#endif

#ifndef NETWORK_LINK_GBPS
#define NETWORK_LINK_GBPS       6.25
#endif

#define FACTOR_COUNT            7
#define BASELINE_COUNT          6
#define DISTRO_COUNT            2
#define DUMP_CHUNK_SIZE         4096

typedef struct {
    size_t memory_budget_bytes;
    int hm_buckets;
    int hm_entries;
    int d_table_size;
    int e_table_size;
    int f_table_size;
    int cms_width;
    int gcms_width;
} size_profile_t;

typedef struct {
    size_t a_per_instance;
    size_t bc_per_instance;
    size_t d_per_instance;
    size_t e_per_instance;
    size_t f_per_instance;
    size_t f_shared_cms;
} memory_profile_t;

typedef struct {
    double agg_time;
    double dump_time;
    double reduce_time;
    double net_io_time;
    double jct;
    double agg_rate;
    size_t out_len;
    size_t final_unique;
} metric_row_t;

typedef struct {
    const kv_pair_t *data;
    size_t n;
    aggregator_array_t *arr;
    pthread_barrier_t *barrier;
    int row;
    int col;
    int core_hint;

    double t_start;
    double t_agg;
    double t_end;
    size_t out_len;
    kv_pair_t *out_buf;
} mapper_arg_t;

typedef struct {
    const kv_pair_t *partial;
    size_t len;
    int reducer_buckets;
    int core_hint;
    double reduce_time;
    size_t final_unique;
} reducer_arg_t;

static const int g_denominators[FACTOR_COUNT] = {64, 32, 16, 8, 4, 2, 1};
static const char *g_factor_labels[FACTOR_COUNT] = {
    "1/64", "1/32", "1/16", "1/8", "1/4", "1/2", "1"
};
static const char *g_baseline_labels[BASELINE_COUNT] = {"A", "B", "C", "D", "E", "F"};
static const char *g_distro_labels[DISTRO_COUNT] = {"uniform", "zipf"};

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
    if (raw < 2u) {
        raw = 2u;
    }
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

static void usage(const char *prog)
{
    fprintf(stderr,
            "Usage: %s [total_entries distinct_keys mapper_threads]\n"
            "Defaults: %llu %d %d\n",
            prog,
            (unsigned long long)DEFAULT_TOTAL_ENTRIES,
            DEFAULT_DISTINCT_KEYS,
            DEFAULT_MAPPER_THREADS);
}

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
    fprintf(fp, "[%s] ", stamp);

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

static int is_prime(unsigned int n)
{
    if (n < 2) {
        return 0;
    }
    if (n < 4) {
        return 1;
    }
    if ((n % 2u) == 0u || (n % 3u) == 0u) {
        return 0;
    }
    for (unsigned int i = 5; i * i <= n; i += 6) {
        if ((n % i) == 0u || (n % (i + 2)) == 0u) {
            return 0;
        }
    }
    return 1;
}

static unsigned int prev_prime_le(unsigned int n)
{
    if (n <= 2u) {
        return 2u;
    }
    while (n > 2u && !is_prime(n)) {
        n--;
    }
    return n;
}

static size_t factor_budget(size_t max_budget_bytes, int denominator)
{
    size_t budget = (max_budget_bytes + (size_t)denominator - 1u) / (size_t)denominator;
    return budget > 0 ? budget : 1u;
}

static size_profile_t make_size_profile(size_t memory_budget_bytes,
                                        int shared_cms_width,
                                        double hm_bucket_ratio)
{
    size_profile_t p;
    unsigned int budget = (memory_budget_bytes > (size_t)UINT_MAX)
        ? UINT_MAX
        : (unsigned int)memory_budget_bytes;
    size_t hm_oh = sizeof(hm_agg_mirror_t);
    size_t arr_oh = sizeof(arr_agg_mirror_t);
    size_t cms_oh = sizeof(cms_hdr_mirror_t);
    size_t shared_arr_oh = sizeof(arr_shared_mirror_t);
    unsigned int e_raw;
    unsigned int d_raw;
    unsigned int e_avail;
    unsigned int e_cms_bytes;
    unsigned int e_table_bytes;

    p.memory_budget_bytes = memory_budget_bytes;
    hm_bucket_ratio = sanitize_hm_bucket_ratio(hm_bucket_ratio);

    if (budget > hm_oh) {
        double bytes_per_entry =
            sizeof(hm_entry_mirror_t) + hm_bucket_ratio * (double)sizeof(hm_entry_mirror_t *);
        e_raw = (bytes_per_entry > 0.0)
            ? (unsigned int)((budget - (unsigned int)hm_oh) / bytes_per_entry)
            : 1u;
        if (e_raw < 2u) {
            e_raw = 2u;
        }
        p.hm_entries = (int)prev_prime_le(e_raw);
        d_raw = (unsigned int)(hm_bucket_ratio * (double)p.hm_entries);
        if (d_raw < 2u) {
            d_raw = 2u;
        }
        p.hm_buckets = (int)prev_prime_le(d_raw);
    } else {
        p.hm_entries = 2;
        p.hm_buckets = 2;
    }

    if (budget > arr_oh) {
        d_raw = (unsigned int)((budget - arr_oh) / sizeof(arr_slot_mirror_t));
        if (d_raw < 2u) {
            d_raw = 2u;
        }
        p.d_table_size = (int)prev_prime_le(d_raw);
    } else {
        p.d_table_size = 2;
    }

    if (budget > arr_oh + cms_oh) {
        e_avail = budget - (unsigned int)(arr_oh + cms_oh);
        e_cms_bytes = (unsigned int)(e_avail * AUTO_CMS_RATIO);
        e_table_bytes = e_avail - e_cms_bytes;
        p.cms_width = (int)(e_cms_bytes / CMS_DEPTH_VALUE);
        if (p.cms_width < 1) {
            p.cms_width = 1;
        }
        d_raw = e_table_bytes / (unsigned int)sizeof(arr_slot_mirror_t);
        if (d_raw < 2u) {
            d_raw = 2u;
        }
        p.e_table_size = (int)prev_prime_le(d_raw);
    } else {
        p.cms_width = 1;
        p.e_table_size = 2;
    }

    if (budget > shared_arr_oh) {
        d_raw = (unsigned int)((budget - shared_arr_oh) / sizeof(arr_slot_mirror_t));
        if (d_raw < 2u) {
            d_raw = 2u;
        }
        p.f_table_size = (int)prev_prime_le(d_raw);
    } else {
        p.f_table_size = 2;
    }
    p.gcms_width = shared_cms_width > 0 ? shared_cms_width : 1;
    return p;
}

static aggregator_array_config_t make_mapper_config(aggregator_type_t type,
                                                    int mapper_threads,
                                                    const size_profile_t *profile)
{
    aggregator_array_config_t cfg;

    memset(&cfg, 0, sizeof(cfg));
    cfg.type = type;
    cfg.op_mode = AGGR_OP_REDUCE;
    cfg.nrows = mapper_threads;
    cfg.ncols = 1;
    cfg.reduce_fn = reduce_to_one;

    cfg.hm_num_buckets = profile->hm_buckets;
    cfg.hm_max_entries = profile->hm_entries;

    cfg.cms_depth = CMS_DEPTH_VALUE;
    cfg.cms_width = profile->cms_width;
    cfg.cms_aging_interval = CMS_AGING_INTERVAL_VALUE;
    cfg.cms_estimate_interval = CMS_EST_INTERVAL_VALUE;

    cfg.gcms_depth = F_CMS_DEPTH_VALUE;
    cfg.gcms_width = profile->gcms_width;
    cfg.gcms_aging_interval = F_CMS_AGING_INTERVAL_VALUE;
    cfg.gcms_estimate_interval = F_EST_INTERVAL_VALUE;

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

static void log_size_profile(FILE *summary,
                             const char *factor_label,
                             const size_profile_t *profile)
{
    summary_printf(summary,
                   "size factor %s: mapper_budget=%zu B, hm_entries=%d, hm_buckets=%d, "
                   "D_table=%d, E_table=%d, E_cms_width=%d, F_table=%d, shared_cms_width=%d\n",
                   factor_label,
                   profile->memory_budget_bytes,
                   profile->hm_entries,
                   profile->hm_buckets,
                   profile->d_table_size,
                   profile->e_table_size,
                   profile->cms_width,
                   profile->f_table_size,
                   profile->gcms_width);
}

static int profile_can_hold_distinct(const size_profile_t *profile, int distinct_keys)
{
    return profile->hm_entries >= distinct_keys
        && profile->d_table_size >= distinct_keys
        && profile->e_table_size >= distinct_keys
        && profile->f_table_size >= distinct_keys;
}

static size_t compute_shared_max_budget(int distinct_keys,
                                        int shared_cms_width,
                                        double hm_bucket_ratio)
{
    size_t low = 1;
    size_t high = 1024;
    size_profile_t profile;

    profile = make_size_profile(high, shared_cms_width, hm_bucket_ratio);
    while (!profile_can_hold_distinct(&profile, distinct_keys)) {
        if (high > (SIZE_MAX / 2u)) {
            fprintf(stderr, "budget search overflow\n");
            exit(1);
        }
        high *= 2u;
        profile = make_size_profile(high, shared_cms_width, hm_bucket_ratio);
    }

    while (low < high) {
        size_t mid = low + (high - low) / 2u;
        size_profile_t profile = make_size_profile(mid, shared_cms_width, hm_bucket_ratio);
        if (profile_can_hold_distinct(&profile, distinct_keys)) {
            high = mid;
        } else {
            low = mid + 1u;
        }
    }

    return high;
}

static memory_profile_t make_memory_profile(const size_profile_t *profile, int mapper_threads)
{
    memory_profile_t mem;
    (void)mapper_threads;

    mem.a_per_instance = HM_MEM_BYTES(profile->hm_buckets, profile->hm_entries);
    mem.bc_per_instance = HM_MEM_BYTES(profile->hm_buckets, profile->hm_entries);
    mem.d_per_instance = ARR_MEM_BYTES(profile->d_table_size);
    mem.e_per_instance = ARR_MEM_BYTES(profile->e_table_size)
        + CMS_MEM_BYTES(CMS_DEPTH_VALUE, profile->cms_width);
    mem.f_per_instance = SHARED_ARR_MEM_BYTES(profile->f_table_size);
    mem.f_shared_cms = ATOMIC_CMS_MEM_BYTES(F_CMS_DEPTH_VALUE, profile->gcms_width);
    return mem;
}

static void log_memory_profile(FILE *summary,
                               const char *factor_label,
                               const size_profile_t *profile,
                               const size_profile_t *a_profile,
                               int mapper_threads)
{
    memory_profile_t mem = make_memory_profile(profile, mapper_threads);
    memory_profile_t a_mem = make_memory_profile(a_profile, mapper_threads);

    summary_printf(summary,
                   "  memory factor %s: shared mapper limit=%zu B per instance across B/C/D/E/F-table\n",
                   factor_label,
                   profile->memory_budget_bytes);
    summary_printf(summary,
                   "    A: reference per_instance=%zu B, total=%zu B, hm_buckets=%d, modeled_entries=%d (fixed scale-1 reference)\n",
                   a_mem.a_per_instance,
                   a_mem.a_per_instance * (size_t)mapper_threads,
                   a_profile->hm_buckets,
                   a_profile->hm_entries);
    summary_printf(summary,
                   "    B/C: actual_per_instance=%zu B, total=%zu B, hm_buckets=%d, hm_entries=%d\n",
                   mem.bc_per_instance,
                   mem.bc_per_instance * (size_t)mapper_threads,
                   profile->hm_buckets,
                   profile->hm_entries);
    summary_printf(summary,
                   "    D: actual_per_instance=%zu B, total=%zu B, table_slots=%d\n",
                   mem.d_per_instance,
                   mem.d_per_instance * (size_t)mapper_threads,
                   profile->d_table_size);
    summary_printf(summary,
                   "    E: actual_per_instance=%zu B, total=%zu B, table_slots=%d, cms_depth=%d, cms_width=%d\n",
                   mem.e_per_instance,
                   mem.e_per_instance * (size_t)mapper_threads,
                   profile->e_table_size,
                   CMS_DEPTH_VALUE,
                   profile->cms_width);
    summary_printf(summary,
                   "    F: table_per_instance=%zu B, table_total=%zu B, table_slots=%d, "
                   "shared_cms=%zu B (depth=%d, width=%d), grand_total=%zu B\n",
                   mem.f_per_instance,
                   mem.f_per_instance * (size_t)mapper_threads,
                   profile->f_table_size,
                   mem.f_shared_cms,
                   F_CMS_DEPTH_VALUE,
                   profile->gcms_width,
                   mem.f_per_instance * (size_t)mapper_threads + mem.f_shared_cms);
}

static size_t count_unique(const kv_pair_t *src, size_t n)
{
    int *keys;
    int *buf;
    int *cnt;
    size_t unique = 0;

    if (n == 0) {
        return 0;
    }

    keys = (int *)malloc(n * sizeof(int));
    buf = (int *)malloc(n * sizeof(int));
    cnt = (int *)calloc(65536u, sizeof(int));
    if (!keys || !buf || !cnt) {
        perror("count_unique malloc");
        free(keys);
        free(buf);
        free(cnt);
        exit(1);
    }

    for (size_t i = 0; i < n; i++) {
        keys[i] = src[i].key;
    }

    for (size_t i = 0; i < n; i++) {
        cnt[keys[i] & 0xFFFF]++;
    }
    for (int i = 1; i < 65536; i++) {
        cnt[i] += cnt[i - 1];
    }
    for (int i = (int)n - 1; i >= 0; i--) {
        buf[--cnt[keys[i] & 0xFFFF]] = keys[i];
    }

    memset(cnt, 0, 65536u * sizeof(int));
    for (size_t i = 0; i < n; i++) {
        cnt[(buf[i] >> 16) & 0xFFFF]++;
    }
    for (int i = 1; i < 65536; i++) {
        cnt[i] += cnt[i - 1];
    }
    for (int i = (int)n - 1; i >= 0; i--) {
        keys[--cnt[(buf[i] >> 16) & 0xFFFF]] = buf[i];
    }

    unique = 1;
    for (size_t i = 1; i < n; i++) {
        if (keys[i] != keys[i - 1]) {
            unique++;
        }
    }

    free(keys);
    free(buf);
    free(cnt);
    return unique;
}

static void *mapper_thread_main(void *arg)
{
    mapper_arg_t *t = (mapper_arg_t *)arg;
    kv_pair_t *work_buf = NULL;
    kv_pair_t *dump_buf = NULL;
    size_t out_cap = (t->n > 0) ? t->n : 1u;
    size_t out_pos = 0;
    int leftover = 0;

    pin_thread_to_core(t->core_hint);

    work_buf = (kv_pair_t *)malloc(out_cap * sizeof(kv_pair_t));
    t->out_buf = (kv_pair_t *)malloc(out_cap * sizeof(kv_pair_t));
    dump_buf = (kv_pair_t *)malloc(DUMP_CHUNK_SIZE * sizeof(kv_pair_t));
    if (!work_buf || !t->out_buf || !dump_buf) {
        perror("mapper_thread_main malloc");
        free(work_buf);
        free(t->out_buf);
        free(dump_buf);
        t->out_buf = NULL;
        t->out_len = 0;
        return NULL;
    }

    if (t->n > 0) {
        memcpy(work_buf, t->data, t->n * sizeof(kv_pair_t));
    }

    pthread_barrier_wait(t->barrier);
    t->t_start = now_s();

    leftover = aggregator_array_insert(t->arr, t->row, t->col, work_buf, (int)t->n, 1.0);
    if (leftover > 0) {
        memcpy(t->out_buf, work_buf, (size_t)leftover * sizeof(kv_pair_t));
        out_pos += (size_t)leftover;
    }
    t->t_agg = now_s();

    for (;;) {
        int dumped = aggregator_array_dump(t->arr, t->row, t->col, dump_buf, DUMP_CHUNK_SIZE);
        if (dumped <= 0) {
            break;
        }
        memcpy(t->out_buf + out_pos, dump_buf, (size_t)dumped * sizeof(kv_pair_t));
        out_pos += (size_t)dumped;
    }

    t->t_end = now_s();
    t->out_len = out_pos;

    free(work_buf);
    free(dump_buf);
    return NULL;
}

static size_t run_reducer(const kv_pair_t *partial,
                          size_t len,
                          int reducer_buckets,
                          double *reduce_time)
{
    hashmap_aggregator_t *red;
    kv_pair_t *buf;
    double t0;
    double t1;
    int dumped;

    red = hashmap_aggregator_init(reducer_buckets, 0, reduce_to_one);
    if (!red) {
        fprintf(stderr, "reducer init failed\n");
        exit(1);
    }

    buf = (kv_pair_t *)malloc(((len > 0) ? len : 1u) * sizeof(kv_pair_t));
    if (!buf) {
        perror("run_reducer malloc");
        hashmap_aggregator_destroy(red);
        exit(1);
    }

    t0 = now_s();
    for (size_t i = 0; i < len; i++) {
        hashmap_aggregator_reduce(red, partial[i].key, partial[i].val);
    }
    dumped = hashmap_aggregator_dump_and_delete(red, buf, (len > 0) ? len : 1u);
    t1 = now_s();

    free(buf);
    hashmap_aggregator_destroy(red);
    *reduce_time = t1 - t0;
    return dumped > 0 ? (size_t)dumped : 0u;
}

static void *reducer_thread_main(void *arg)
{
    reducer_arg_t *r = (reducer_arg_t *)arg;
    pin_thread_to_core(r->core_hint);
    r->final_unique = run_reducer(r->partial, r->len, r->reducer_buckets, &r->reduce_time);
    return NULL;
}

static metric_row_t run_single_baseline(const kv_pair_t *data,
                                        size_t total_entries,
                                        int mapper_threads,
                                        const aggregator_array_config_t *cfg,
                                        int reducer_buckets)
{
    aggregator_array_t *arr;
    mapper_arg_t *args;
    pthread_t *mappers;
    pthread_barrier_t barrier;
    pthread_t reducer_tid;
    reducer_arg_t reducer_arg;
    size_t chunk;
    size_t total_out = 0;
    kv_pair_t *combined = NULL;
    size_t combined_pos = 0;
    double out_bytes = 0.0;
    double t_start_min = DBL_MAX;
    double t_agg_max = -DBL_MAX;
    double t_end_max = -DBL_MAX;
    metric_row_t row;

    memset(&row, 0, sizeof(row));

    arr = aggregator_array_init(cfg);
    if (!arr) {
        fprintf(stderr, "aggregator_array_init failed\n");
        exit(1);
    }

    args = (mapper_arg_t *)calloc((size_t)mapper_threads, sizeof(mapper_arg_t));
    mappers = (pthread_t *)malloc((size_t)mapper_threads * sizeof(pthread_t));
    if (!args || !mappers) {
        perror("run_single_baseline alloc");
        aggregator_array_destroy(&arr);
        free(args);
        free(mappers);
        exit(1);
    }

    pthread_barrier_init(&barrier, NULL, (unsigned int)mapper_threads);
    chunk = total_entries / (size_t)mapper_threads;

    for (int i = 0; i < mapper_threads; i++) {
        args[i].data = data + (size_t)i * chunk;
        args[i].n = (i == mapper_threads - 1)
            ? total_entries - (size_t)i * chunk
            : chunk;
        args[i].arr = arr;
        args[i].barrier = &barrier;
        args[i].row = i;
        args[i].col = 0;
        args[i].core_hint = i;
        if (pthread_create(&mappers[i], NULL, mapper_thread_main, &args[i]) != 0) {
            perror("pthread_create");
            aggregator_array_destroy(&arr);
            free(args);
            free(mappers);
            exit(1);
        }
    }

    for (int i = 0; i < mapper_threads; i++) {
        pthread_join(mappers[i], NULL);
        total_out += args[i].out_len;
        if (args[i].t_start < t_start_min) {
            t_start_min = args[i].t_start;
        }
        if (args[i].t_agg > t_agg_max) {
            t_agg_max = args[i].t_agg;
        }
        if (args[i].t_end > t_end_max) {
            t_end_max = args[i].t_end;
        }
    }

    combined = (kv_pair_t *)malloc(((total_out > 0) ? total_out : 1u) * sizeof(kv_pair_t));
    if (!combined) {
        perror("combined malloc");
        aggregator_array_destroy(&arr);
        free(args);
        free(mappers);
        exit(1);
    }

    for (int i = 0; i < mapper_threads; i++) {
        if (args[i].out_len > 0) {
            memcpy(combined + combined_pos, args[i].out_buf, args[i].out_len * sizeof(kv_pair_t));
            combined_pos += args[i].out_len;
        }
        free(args[i].out_buf);
    }

    reducer_arg.partial = combined;
    reducer_arg.len = total_out;
    reducer_arg.reducer_buckets = reducer_buckets;
    reducer_arg.core_hint = mapper_threads;
    reducer_arg.reduce_time = 0.0;
    reducer_arg.final_unique = 0;

    if (pthread_create(&reducer_tid, NULL, reducer_thread_main, &reducer_arg) != 0) {
        perror("reducer pthread_create");
        aggregator_array_destroy(&arr);
        free(combined);
        free(args);
        free(mappers);
        exit(1);
    }
    pthread_join(reducer_tid, NULL);

    row.agg_time = (t_start_min < DBL_MAX && t_agg_max > -DBL_MAX) ? (t_agg_max - t_start_min) : 0.0;
    row.dump_time = (t_agg_max > -DBL_MAX && t_end_max > -DBL_MAX) ? (t_end_max - t_agg_max) : 0.0;
    row.reduce_time = reducer_arg.reduce_time;
    row.out_len = total_out;
    row.final_unique = reducer_arg.final_unique;
    out_bytes = (double)row.out_len * sizeof(kv_pair_t);
    row.net_io_time = out_bytes / (NETWORK_LINK_GBPS * 1e9);
    row.jct = row.agg_time + row.dump_time
#if ENABLE_NETWORK_PENALTY
        + row.net_io_time
#endif
        + row.reduce_time;

    aggregator_array_destroy(&arr);
    pthread_barrier_destroy(&barrier);
    free(combined);
    free(args);
    free(mappers);
    return row;
}

static double compute_agg_rate(size_t total_entries, size_t ideal_out, size_t actual_out)
{
    if (ideal_out == actual_out) {
        if (total_entries <= ideal_out) {
            return 100.0;
        }
    }

    if (ideal_out > total_entries) {
        return 0.0;
    }

    size_t ideal_comp = total_entries - ideal_out;
    if (ideal_comp == 0) {
        return (actual_out == ideal_out) ? 100.0 : 0.0;
    }

    size_t actual_comp = (actual_out < total_entries) ? (total_entries - actual_out) : 0u;
    double rate = ((double)actual_comp / (double)ideal_comp) * 100.0;
    if (rate < 0.0) {
        rate = 0.0;
    }
    if (rate > 100.0) {
        rate = 100.0;
    }
    return rate;
}

static void write_metric_csv(const char *path,
                             const double matrix[FACTOR_COUNT][BASELINE_COUNT])
{
    FILE *fp = fopen(path, "w");
    if (!fp) {
        perror(path);
        exit(1);
    }

    fprintf(fp, "SizeFactor");
    for (int b = 0; b < BASELINE_COUNT; b++) {
        fprintf(fp, ",%s", g_baseline_labels[b]);
    }
    fputc('\n', fp);

    for (int f = 0; f < FACTOR_COUNT; f++) {
        fprintf(fp, "%s", g_factor_labels[f]);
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

static void log_default_run_note(FILE *summary,
                                 size_t total_entries,
                                 int distinct_keys,
                                 int mapper_threads,
                                 int used_defaults)
{
    if (!used_defaults) {
        return;
    }

    summary_printf(summary,
                   "No CLI arguments supplied. Running with defaults: total_entries=%zu, "
                   "distinct_keys=%d, mapper_threads=%d\n",
                   total_entries,
                   distinct_keys,
                   mapper_threads);
}

static void log_settings(FILE *summary,
                         size_t total_entries,
                         int distinct_keys,
                         int mapper_threads,
                         const size_profile_t profiles[FACTOR_COUNT],
                         const size_profile_t *max_profile)
{
    summary_printf(summary, "Benchmark sweep settings\n");
    summary_printf(summary, "  total_entries=%zu\n", total_entries);
    summary_printf(summary, "  distinct_keys=%d\n", distinct_keys);
    summary_printf(summary, "  mapper_threads=%d\n", mapper_threads);
    summary_printf(summary, "  reducer baseline=A (unlimited hashmap)\n");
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
    summary_printf(summary, "  factor order=%s,%s,%s,%s,%s,%s,%s\n",
                   g_factor_labels[0], g_factor_labels[1], g_factor_labels[2],
                   g_factor_labels[3], g_factor_labels[4], g_factor_labels[5],
                   g_factor_labels[6]);
    summary_printf(summary,
                   "  bounded baselines B/C/D/E/F-table share the same per-instance memory limit "
                   "at each size factor.\n");
    summary_printf(summary,
                   "  baseline F's shared CMS is budgeted separately and kept fixed across size factors.\n");
    summary_printf(summary,
                   "  baseline A is a fixed reference mapper configuration using the scale-1 profile "
                   "and is computed once per distribution, then replicated across CSV rows.\n");
    summary_printf(summary,
                   "  scale 1 maximum fair memory limit=%zu B per mapper instance\n",
                   max_profile->memory_budget_bytes);
    summary_printf(summary,
                   "  scale 1 actual structures: hm_entries=%d, hm_buckets=%d, D_table=%d, "
                   "E_table=%d, E_cms_width=%d, F_table=%d, shared_cms_width=%d\n",
                   max_profile->hm_entries,
                   max_profile->hm_buckets,
                   max_profile->d_table_size,
                   max_profile->e_table_size,
                   max_profile->cms_width,
                   max_profile->f_table_size,
                   max_profile->gcms_width);
    for (int i = 0; i < FACTOR_COUNT; i++) {
        log_size_profile(summary, g_factor_labels[i], &profiles[i]);
        log_memory_profile(summary, g_factor_labels[i], &profiles[i], max_profile, mapper_threads);
    }
}

static void run_distribution(FILE *summary,
                             const char *distro_label,
                             kv_pair_t *data,
                             size_t total_entries,
                             size_t generated_distinct,
                             size_t actual_unique,
                             int mapper_threads,
                             int reducer_buckets,
                             const size_profile_t *a_profile,
                             const size_profile_t profiles[FACTOR_COUNT],
                             double aggrate_csv[FACTOR_COUNT][BASELINE_COUNT],
                             double jct_csv[FACTOR_COUNT][BASELINE_COUNT])
{
    metric_row_t baseline_a;
    aggregator_array_config_t cfg_a;
    size_t ideal_out;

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

    cfg_a = make_mapper_config(AGGR_HASHMAP_UNLIMITED, mapper_threads, a_profile);
    baseline_a = run_single_baseline(data, total_entries, mapper_threads, &cfg_a, reducer_buckets);
    baseline_a.agg_rate = 100.0;
    ideal_out = baseline_a.out_len;

    summary_printf(summary,
                   "result distribution=%s baseline=A agg_time=%.6f dump_time=%.6f "
                   "reduce_time=%.6f net_io_time=%.6f jct=%.6f out_len=%zu final_unique=%zu agg_rate=%.2f\n",
                   distro_label,
                   baseline_a.agg_time,
                   baseline_a.dump_time,
                   baseline_a.reduce_time,
                   baseline_a.net_io_time,
                   baseline_a.jct,
                   baseline_a.out_len,
                   baseline_a.final_unique,
                   baseline_a.agg_rate);

    for (int f = 0; f < FACTOR_COUNT; f++) {
        aggrate_csv[f][0] = baseline_a.agg_rate;
        jct_csv[f][0] = baseline_a.jct;
    }

    for (int f = 0; f < FACTOR_COUNT; f++) {
        aggregator_type_t baseline_types[BASELINE_COUNT] = {
            AGGR_HASHMAP_UNLIMITED,
            AGGR_HASHMAP_STABLE,
            AGGR_HASHMAP_FLUSH,
            AGGR_ARRAY_FIFO,
            AGGR_ARRAY_CMS,
            AGGR_ARRAY_GLOBAL_CMS
        };
        memory_profile_t mem = make_memory_profile(&profiles[f], mapper_threads);

        summary_printf(summary,
                       "distribution=%s factor=%s run context: mapper_limit=%zu B per instance\n",
                       distro_label,
                       g_factor_labels[f],
                       profiles[f].memory_budget_bytes);
        log_memory_profile(summary, g_factor_labels[f], &profiles[f], a_profile, mapper_threads);

        for (int b = 1; b < BASELINE_COUNT; b++) {
            aggregator_array_config_t cfg = make_mapper_config(
                baseline_types[b], mapper_threads, &profiles[f]);
            metric_row_t row;

            switch (b) {
            case 1:
            case 2:
                summary_printf(summary,
                               "running distribution=%s factor=%s baseline=%s "
                               "(actual_per_instance=%zu B, hm_buckets=%d, hm_entries=%d)\n",
                               distro_label,
                               g_factor_labels[f],
                               g_baseline_labels[b],
                               mem.bc_per_instance,
                               profiles[f].hm_buckets,
                               profiles[f].hm_entries);
                break;
            case 3:
                summary_printf(summary,
                               "running distribution=%s factor=%s baseline=%s "
                               "(actual_per_instance=%zu B, table_slots=%d)\n",
                               distro_label,
                               g_factor_labels[f],
                               g_baseline_labels[b],
                               mem.d_per_instance,
                               profiles[f].d_table_size);
                break;
            case 4:
                summary_printf(summary,
                               "running distribution=%s factor=%s baseline=%s "
                               "(actual_per_instance=%zu B, table_slots=%d, cms_depth=%d, cms_width=%d)\n",
                               distro_label,
                               g_factor_labels[f],
                               g_baseline_labels[b],
                               mem.e_per_instance,
                               profiles[f].e_table_size,
                               CMS_DEPTH_VALUE,
                               profiles[f].cms_width);
                break;
            case 5:
                summary_printf(summary,
                               "running distribution=%s factor=%s baseline=%s "
                               "(table_per_instance=%zu B, table_slots=%d, shared_cms=%zu B, depth=%d, width=%d)\n",
                               distro_label,
                               g_factor_labels[f],
                               g_baseline_labels[b],
                               mem.f_per_instance,
                               profiles[f].f_table_size,
                               mem.f_shared_cms,
                               F_CMS_DEPTH_VALUE,
                               profiles[f].gcms_width);
                break;
            default:
                break;
            }

            row = run_single_baseline(data, total_entries, mapper_threads, &cfg, reducer_buckets);
            row.agg_rate = compute_agg_rate(total_entries, ideal_out, row.out_len);

            aggrate_csv[f][b] = row.agg_rate;
            jct_csv[f][b] = row.jct;

            summary_printf(summary,
                           "result distribution=%s factor=%s baseline=%s agg_time=%.6f "
                           "dump_time=%.6f reduce_time=%.6f net_io_time=%.6f jct=%.6f out_len=%zu "
                           "final_unique=%zu agg_rate=%.2f\n",
                           distro_label,
                           g_factor_labels[f],
                           g_baseline_labels[b],
                           row.agg_time,
                           row.dump_time,
                           row.reduce_time,
                           row.net_io_time,
                           row.jct,
                           row.out_len,
                           row.final_unique,
                           row.agg_rate);
        }
    }
}

int main(int argc, char **argv)
{
    size_t total_entries = DEFAULT_TOTAL_ENTRIES;
    int distinct_keys = DEFAULT_DISTINCT_KEYS;
    int mapper_threads = DEFAULT_MAPPER_THREADS;
    int used_defaults = 1;
    int shared_cms_width;
    size_t max_budget_bytes;
    size_profile_t profiles[FACTOR_COUNT];
    size_profile_t max_profile;
    int reducer_buckets;
    FILE *summary;
    int *key_pool;
    kv_pair_t *uniform_data;
    kv_pair_t *zipf_data;
    size_t generated_uniform_distinct;
    size_t generated_zipf_distinct;
    size_t uniform_unique;
    size_t zipf_unique;
    double aggrate_csv[DISTRO_COUNT][FACTOR_COUNT][BASELINE_COUNT];
    double jct_csv[DISTRO_COUNT][FACTOR_COUNT][BASELINE_COUNT];
    char path[PATH_MAX];

    if (argc != 1 && argc != 4) {
        usage(argv[0]);
        return 1;
    }

    if (argc == 4) {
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

        mapper_threads = (int)strtol(argv[3], &end, 10);
        if (!end || *end != '\0' || mapper_threads <= 0) {
            fprintf(stderr, "invalid mapper_threads: %s\n", argv[3]);
            return 1;
        }

        total_entries = (size_t)parsed_total;
        used_defaults = 0;
    }

    ensure_results_dir();

    snprintf(path, sizeof(path), "results/summary.log");
    summary = fopen(path, "w");
    if (!summary) {
        perror(path);
        return 1;
    }

    log_default_run_note(summary, total_entries, distinct_keys, mapper_threads,
                         used_defaults);

    shared_cms_width = distinct_keys;
    max_budget_bytes = compute_shared_max_budget(distinct_keys, shared_cms_width,
                                                 MAPPER_HM_BUCKET_RATIO);
    max_profile = make_size_profile(max_budget_bytes, shared_cms_width,
                                    MAPPER_HM_BUCKET_RATIO);
    for (int i = 0; i < FACTOR_COUNT; i++) {
        profiles[i] = make_size_profile(
            factor_budget(max_budget_bytes, g_denominators[i]),
            shared_cms_width,
            MAPPER_HM_BUCKET_RATIO);
    }
    reducer_buckets = hm_bucket_count_for_entries(
        max_profile.hm_entries, REDUCER_HM_BUCKET_RATIO);

    memset(aggrate_csv, 0, sizeof(aggrate_csv));
    memset(jct_csv, 0, sizeof(jct_csv));

    log_settings(summary, total_entries, distinct_keys, mapper_threads,
                 profiles, &max_profile);

    summary_printf(summary, "generating key pool with seed=42\n");
    srand(42);
    key_pool = generate_key_pool(distinct_keys);
    if (!key_pool) {
        fprintf(stderr, "generate_key_pool failed\n");
        fclose(summary);
        return 1;
    }

    uniform_data = (kv_pair_t *)malloc(total_entries * sizeof(kv_pair_t));
    zipf_data = (kv_pair_t *)malloc(total_entries * sizeof(kv_pair_t));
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
    generated_uniform_distinct = (size_t)generate_uniform_kv_pairs(
        uniform_data,
        (int)total_entries,
        distinct_keys,
        key_pool,
        UNIFORM_MODE_VALUE);

    summary_printf(summary, "generating zipf data with seed=44\n");
    srand(44);
    generated_zipf_distinct = (size_t)generate_zipf_kv_pairs(
        zipf_data,
        (int)total_entries,
        distinct_keys,
        ZIPF_ALPHA_VALUE,
        ZIPF_ORDER_MODE_VALUE,
        key_pool);

    summary_printf(summary, "counting actual global unique keys for uniform\n");
    uniform_unique = count_unique(uniform_data, total_entries);
    summary_printf(summary, "counting actual global unique keys for zipf\n");
    zipf_unique = count_unique(zipf_data, total_entries);

    run_distribution(summary,
                     g_distro_labels[0],
                     uniform_data,
                     total_entries,
                     generated_uniform_distinct,
                     uniform_unique,
                     mapper_threads,
                     reducer_buckets,
                     &max_profile,
                     profiles,
                     aggrate_csv[0],
                     jct_csv[0]);

    run_distribution(summary,
                     g_distro_labels[1],
                     zipf_data,
                     total_entries,
                     generated_zipf_distinct,
                     zipf_unique,
                     mapper_threads,
                     reducer_buckets,
                     &max_profile,
                     profiles,
                     aggrate_csv[1],
                     jct_csv[1]);

    for (int d = 0; d < DISTRO_COUNT; d++) {
        snprintf(path, sizeof(path), "results/%s-AggrRate.csv", g_distro_labels[d]);
        write_metric_csv(path, aggrate_csv[d]);
        summary_printf(summary, "wrote %s\n", path);

        snprintf(path, sizeof(path), "results/%s-JCT.csv", g_distro_labels[d]);
        write_metric_csv(path, jct_csv[d]);
        summary_printf(summary, "wrote %s\n", path);
    }

    summary_printf(summary, "all results written under aggregator/results\n");

    free(key_pool);
    free(uniform_data);
    free(zipf_data);
    fclose(summary);
    return 0;
}
