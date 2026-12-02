#define _GNU_SOURCE
/* ========================================================================= */
/* benchmark_mt.c — Multi-threaded performance comparison of aggregators     */
/* ========================================================================= */
/*
 * Six baselines, each running NUM_THREADS parallel threads:
 *   A  Infinite hashmap per thread (ideal within-thread aggregation)
 *   B  Fixed-size hashmap per thread, reject when full
 *   C  Fixed-size hashmap per thread, dump & swap when full
 *   D  Array aggregator per thread, no CMS, FIFO eviction
 *   E  Array aggregator per thread, private CMS-based eviction
 *   F  Array aggregator per thread, all sharing one global atomic CMS
 *
 * Data is generated once then split into NUM_THREADS equal slices.
 * Time: wall-clock from first thread crossing the barrier to the last thread
 *       completing its final dump (aggregation + dump both included).
 *       agg_time  = max(t_agg_i) - min(t_start_i)
 *       dump_time = max(t_end_i) - max(t_agg_i)
 * Aggregation rate: normalised against MT baseline A (best achievable).
 * Memory: total bytes across all thread instances (plus shared CMS for F).
 */

/* ========================================================================= */
/* §1  CONFIGURABLE PARAMETERS                                               */
/* ========================================================================= */

/* --- Parallelism --- */
#ifndef NUM_THREADS
#define NUM_THREADS             8
#endif

/* --- Data generation (mirrors benchmark.c) --- */
#ifndef TOTAL_ENTRIES
#define TOTAL_ENTRIES           15625000U
#endif
#ifndef DISTINCT_KEYS
#define DISTINCT_KEYS           524288
#endif
#ifndef UNIFORM_MODE
#define UNIFORM_MODE            0
#endif
#ifndef ZIPF_ALPHA
#define ZIPF_ALPHA              1.0
#endif
#ifndef ZIPF_ORDER_MODE
#define ZIPF_ORDER_MODE         0
#endif

/* --- Aggregator capacities (manual mode) --- */
#ifndef HASHMAP_BUCKETS
#define HASHMAP_BUCKETS         1021
#endif
#ifndef HASHMAP_MAX_ENTRIES
#define HASHMAP_MAX_ENTRIES     15859
#endif
#ifndef D_TABLE_SIZE
#define D_TABLE_SIZE            16369
#endif
#ifndef E_TABLE_SIZE
#define E_TABLE_SIZE            16369
#endif

/* --- Private CMS for baseline E (per-thread) --- */
#ifndef CMS_DEPTH
#define CMS_DEPTH               2
#endif
#ifndef CMS_WIDTH
#define CMS_WIDTH               32768
#endif
#ifndef CMS_EST_INTERVAL
#define CMS_EST_INTERVAL        0
#endif
#ifndef CMS_AGING_INTERVAL
#define CMS_AGING_INTERVAL      0
#endif

/* --- Shared atomic CMS for baseline F ---
 * F_CMS_WIDTH: always uses the manually set value, independent of auto sizing.
 * F_CMS_AGING_INTERVAL: set higher than E's because all threads contribute
 *   increments (roughly NUM_THREADS × CMS_EST_INTERVAL × E's rate).
 *   Defaults to 0 (disabled) to avoid over-aging out of the box. */
#ifndef F_CMS_DEPTH
#define F_CMS_DEPTH             2
#endif
#ifndef F_CMS_WIDTH
#define F_CMS_WIDTH             131072
#endif
#ifndef F_CMS_AGING_INTERVAL
#define F_CMS_AGING_INTERVAL    0
#endif
/* Per-aggregator sampling interval for F (same role as CMS_EST_INTERVAL). */
#ifndef F_EST_INTERVAL
#define F_EST_INTERVAL          100
#endif

/* --- Auto-size mode (same switch as benchmark.c) --- */
#ifndef USE_MAX_AGGREGATOR_SIZE
#define USE_MAX_AGGREGATOR_SIZE 1
#endif
#ifndef MAX_AGGREGATOR_SIZE
#define MAX_AGGREGATOR_SIZE     (256 * 1024U)
#endif
#ifndef AUTO_CMS_RATIO
#define AUTO_CMS_RATIO          0.2
#endif

/* --- Benchmark --- */
#ifndef BENCH_REPEATS
#define BENCH_REPEATS           1
#endif
#ifndef LOG_OUTPUT_FILE
#define LOG_OUTPUT_FILE         "benchmark_mt_results.log"
#endif

/* --- Reducer hashmap parameters (deliberately different from phase-1) --- */
#ifndef REDUCER_HM_BUCKETS
#define REDUCER_HM_BUCKETS      32749
#endif

/* --- Network transport penalty ---
 * When ENABLE_NETWORK_PENALTY == 1, the phase-1 output (out_len kv pairs) is
 * assumed to travel over a link of NETWORK_LINK_GBPS Gbps before the reducer
 * can start.  The transfer time is added to JCT.  The "Net I/O (s)" column is
 * always printed so the cost is visible regardless of the switch. */
#ifndef ENABLE_NETWORK_PENALTY
#define ENABLE_NETWORK_PENALTY  1
#endif
#ifndef NETWORK_LINK_GBPS
#define NETWORK_LINK_GBPS       6.25   /* link bandwidth in Gbps */
#endif

/* ========================================================================= */
/* §2  Includes                                                              */
/* ========================================================================= */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#include <time.h>
#include <float.h>
#include <pthread.h>
#include <unistd.h>
#include <sched.h>
#include <errno.h>

#include <log/log.h>
#include <kv_pair/kv_pair.h>
#define ARRAY_AGGREGATOR_KV_PAIR
#include <aggregator/kv_generator.h>
#include <aggregator/array_aggregator.h>
#include <aggregator/hashmap_aggregator.h>
#include <aggregator/atomic_cms.h>
#include <aggregator/array_aggregator_shared.h>

/* ---- Memory accounting mirrors (must stay in sync with implementation) --- */

typedef struct _hentry_mt { int key; int val; struct _hentry_mt *next; } hentry_mt_t;

typedef struct {
    int num_buckets; int max_entries; int count;
    int (*reduce_fn)(int, int);
    hentry_mt_t **buckets;
    pthread_mutex_t lock;
} hm_agg_mt_t;

typedef struct { int key; int val; bool occupied; } aslot_mt_t;

typedef struct { int depth; int width; uint8_t *counters; } cms_hdr_mt_t;

typedef struct {
    int table_size; aslot_mt_t *table; cms_hdr_mt_t *cms;
    int aging_interval; int estimate_interval;
    int (*reduce_fn)(int, int); int insert_count; int cms_update_count;
    pthread_mutex_t lock;
} arr_agg_mt_t;

/* Mirror of struct array_aggregator_shared (fewer fields than arr_agg_mt_t). */
typedef struct {
    int table_size; aslot_mt_t *table; void *cms;
    int estimate_interval; int cms_update_count;
    int (*reduce_fn)(int, int);
    pthread_mutex_t lock;
} arr_shared_mt_t;

#define HM_MEM(buckets, entries) \
    (sizeof(hm_agg_mt_t) \
     + (size_t)(buckets) * sizeof(hentry_mt_t *) \
     + (size_t)(entries) * sizeof(hentry_mt_t))

#define ARR_MEM(tsz) \
    (sizeof(arr_agg_mt_t) + (size_t)(tsz) * sizeof(aslot_mt_t))

#define CMS_MEM(d, w) \
    (sizeof(cms_hdr_mt_t) + (size_t)(d) * (size_t)(w))

#define SHARED_ARR_MEM(tsz) \
    (sizeof(arr_shared_mt_t) + (size_t)(tsz) * sizeof(aslot_mt_t))

/*
 * atomic_cms header: 3 ints + ptr + atomic_uint ≈ 32 bytes on 64-bit Linux.
 * Counter cells are _Atomic uint8_t — same sizeof as uint8_t.
 */
#define ATOMIC_CMS_MEM(d, w) \
    (32u + (size_t)(d) * (size_t)(w))

/* ========================================================================= */
/* §2b  Auto-size computation                                                */
/* ========================================================================= */

#if USE_MAX_AGGREGATOR_SIZE
static int is_prime(unsigned int n)
{
    if (n < 2) return 0;
    if (n < 4) return 1;
    if (n % 2 == 0 || n % 3 == 0) return 0;
    for (unsigned int i = 6; i * i <= n; i += 6) {
        if (n % (i - 1) == 0 || n % (i + 1) == 0) return 0;
    }
    return 1;
}
static unsigned int prev_prime(unsigned int n)
{
    while (n > 1 && !is_prime(n)) n--;
    return n;
}
#endif

static int g_hm_buckets, g_hm_max_entries, g_hm_cap_entries;
static int g_d_table_size, g_e_table_size, g_e_cms_width, g_f_cms_width;

static void compute_sizes(void)
{
#if USE_MAX_AGGREGATOR_SIZE
    unsigned int max_sz = MAX_AGGREGATOR_SIZE;

    size_t hm_oh = sizeof(hm_agg_mt_t);
    unsigned int e_raw = (unsigned int)((max_sz - hm_oh) / 32u);
    g_hm_max_entries = (int)prev_prime(e_raw);
    g_hm_buckets     = (int)prev_prime(2u * e_raw);
    g_hm_cap_entries = DISTINCT_KEYS;

    {
        size_t d_oh = sizeof(arr_agg_mt_t);
        g_d_table_size = (d_oh < max_sz)
            ? (int)prev_prime((unsigned int)((max_sz - d_oh) / sizeof(aslot_mt_t)))
            : 2;
    }

    {
        size_t e_oh = sizeof(arr_agg_mt_t) + sizeof(cms_hdr_mt_t);
        if (e_oh < max_sz) {
            unsigned int avail = max_sz - (unsigned int)e_oh;
            unsigned int cms_b = (unsigned int)(avail * AUTO_CMS_RATIO);
            g_e_table_size = (int)prev_prime((avail - cms_b) / (unsigned int)sizeof(aslot_mt_t));
            g_e_cms_width  = (int)(cms_b / 2u);    /* CMS_DEPTH fixed to 2 */
        } else {
            g_e_table_size = 2; g_e_cms_width = 1;
        }
    }

    /* F: same table size as D (CMS not counted in budget);
     * CMS width is manually set via F_CMS_WIDTH, not auto-sized. */
    g_f_cms_width = F_CMS_WIDTH;

#else
    g_hm_buckets      = HASHMAP_BUCKETS;
    g_hm_max_entries  = HASHMAP_MAX_ENTRIES;
    g_hm_cap_entries  = DISTINCT_KEYS;
    g_d_table_size    = D_TABLE_SIZE;
    g_e_table_size    = E_TABLE_SIZE;
    g_e_cms_width     = CMS_WIDTH;
    g_f_cms_width     = F_CMS_WIDTH;
#endif
}

/* ========================================================================= */
/* §3  Helpers                                                               */
/* ========================================================================= */

static double now_s(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec + ts.tv_nsec * 1e-9;
}

static void pin_thread_to_core(int core_id)
{
    int ncores = (int)sysconf(_SC_NPROCESSORS_ONLN);
    cpu_set_t *cpuset = CPU_ALLOC(ncores);
    if (!cpuset) {
        fprintf(stderr, "Error: CPU_ALLOC failed for core %d\n", core_id);
        exit(1);
    }
    size_t size = CPU_ALLOC_SIZE(ncores);
    CPU_ZERO_S(size, cpuset);
    CPU_SET_S(core_id, size, cpuset);
    if (sched_setaffinity(0, size, cpuset) != 0) {
        fprintf(stderr, "Error: sched_setaffinity failed for core %d: %s\n",
                core_id, strerror(errno));
        CPU_FREE(cpuset);
        exit(1);
    }
    CPU_FREE(cpuset);
}

static int add_fn(int a, int b) { (void)a; (void)b; return 1; }

/*
 * run_reducer — feed partial kv pairs into an unlimited hashmap and dump.
 * Measures time from first reduce call through final dump.
 * Returns the number of fully-unique keys produced.
 */
static size_t run_reducer(const kv_pair_t *partial, size_t len,
                           double *reduce_time)
{
    hashmap_aggregator_t *red =
        hashmap_aggregator_init(REDUCER_HM_BUCKETS, 0 /* unlimited */, add_fn);
    kv_pair_t *rbuf = (kv_pair_t *)malloc(
        (len > 0 ? len : 1) * sizeof(kv_pair_t));
    double t0 = now_s();
    for (size_t i = 0; i < len; i++)
        hashmap_aggregator_reduce(red, partial[i].key, partial[i].val);
    int cnt = hashmap_aggregator_dump(red, rbuf, len > 0 ? (int)len : 1);
    double t1 = now_s();
    free(rbuf);
    hashmap_aggregator_destroy(red);
    *reduce_time = t1 - t0;
    return (size_t)(cnt > 0 ? cnt : 0);
}

static size_t count_unique(const kv_pair_t *src, size_t n)
{
    if (n == 0) return 0;
    int *keys = (int *)malloc(n * sizeof(int));
    int *buf  = (int *)malloc(n * sizeof(int));
    int *cnt  = (int *)calloc(65536, sizeof(int));
    if (!keys || !buf || !cnt) { perror("malloc"); exit(1); }
    for (size_t i = 0; i < n; i++) keys[i] = src[i].key;
    for (size_t i = 0; i < n; i++) cnt[keys[i] & 0xFFFF]++;
    for (int i = 1; i < 65536; i++) cnt[i] += cnt[i - 1];
    for (int i = (int)n - 1; i >= 0; i--)
        buf[--cnt[keys[i] & 0xFFFF]] = keys[i];
    memset(cnt, 0, 65536 * sizeof(int));
    for (size_t i = 0; i < n; i++) cnt[(buf[i] >> 16) & 0xFFFF]++;
    for (int i = 1; i < 65536; i++) cnt[i] += cnt[i - 1];
    for (int i = (int)n - 1; i >= 0; i--)
        keys[--cnt[(buf[i] >> 16) & 0xFFFF]] = buf[i];
    size_t u = 1;
    for (size_t i = 1; i < n; i++) if (keys[i] != keys[i - 1]) u++;
    free(keys); free(buf); free(cnt);
    return u;
}

/* ========================================================================= */
/* §4  Thread argument structures                                            */
/* ========================================================================= */

/*
 * tcommon_t MUST be the first member of every targ_*_t struct.
 * collect() casts (char *)args + i*stride to tcommon_t * to harvest results.
 */
typedef struct {
    /* input (set before thread creation) */
    const kv_pair_t *data;
    size_t                  n;
    pthread_barrier_t      *barrier;
    int                     thread_id;   /* core index for CPU affinity       */
    /* output (written by thread function) */
    size_t                  out_len;     /* evictions + final dump entries       */
    double                  t_start;     /* timestamp just after barrier wait    */
    double                  t_agg;       /* timestamp after aggregation loop     */
    double                  t_end;       /* timestamp after final dump           */
    int                     swaps;       /* C only: number of dump-and-swap ops  */
    /* reducer input: all emitted kv pairs (allocated by thread, freed by wrapper) */
    kv_pair_t       *out_buf;     /* emitted kv pairs for the reducer     */
    size_t                  out_buf_len; /* valid entries in out_buf             */
} tcommon_t;

/* Baselines A and B share this struct; B uses max_entries for full-check. */
typedef struct {
    tcommon_t             c;
    hashmap_aggregator_t *agg;
    int                   max_entries; /* B: fullness threshold; 0 unused for A */
    size_t                dump_cap;    /* size of per-thread dump buffer        */
} targ_hm_t;

/* Baseline C: thread creates/destroys its own aggregators internally. */
typedef struct {
    tcommon_t c;
    int       num_buckets;
    int       max_entries;
} targ_hm_c_t;

/* Baselines D and E share this struct. */
typedef struct {
    tcommon_t           c;
    array_aggregator_t *agg;
    int                 table_size;
} targ_arr_t;

/* Baseline F. */
typedef struct {
    tcommon_t                  c;
    array_aggregator_shared_t *agg;
    int                        table_size;
} targ_shared_t;

/* ---- Aggregation result (returned from each baseline wrapper) ----------- */

typedef struct {
    size_t out_len;
    double agg_time;      /* max(t_agg_i) - min(t_start_i)              */
    double dump_time;     /* max(t_end_i) - max(t_agg_i)                */
    double reduce_time;   /* single-reducer pass after all threads done  */
    int    swaps;
    size_t mem_bytes;     /* total memory for this baseline              */
    size_t final_unique;  /* unique keys after the reducer               */
} bench_result_t;

/* ---- Helpers ------------------------------------------------------------ */

/*
 * Collect per-thread timing and output counts from an array of targ_*_t
 * structs laid out contiguously at the given stride.
 */
static bench_result_t collect(const void *args, int nt, size_t stride)
{
    double t_start_min = DBL_MAX, t_agg_max = -DBL_MAX, t_end_max = -DBL_MAX;
    size_t total_out   = 0;
    int    total_swaps = 0;

    for (int i = 0; i < nt; i++) {
        const tcommon_t *c =
            (const tcommon_t *)((const char *)args + (size_t)i * stride);
        total_out   += c->out_len;
        total_swaps += c->swaps;
        if (c->t_start < t_start_min) t_start_min = c->t_start;
        if (c->t_agg   > t_agg_max)   t_agg_max   = c->t_agg;
        if (c->t_end   > t_end_max)   t_end_max   = c->t_end;
    }

    bench_result_t r;
    r.out_len   = total_out;
    r.agg_time  = t_agg_max  - t_start_min;
    r.dump_time = t_end_max  - t_agg_max;
    r.swaps     = total_swaps;
    r.mem_bytes = 0;   /* filled by caller */
    return r;
}

static void launch_and_join(pthread_t *tids, int nt,
                             void *(*fn)(void *), void *args, size_t stride)
{
    for (int i = 0; i < nt; i++)
        pthread_create(&tids[i], NULL, fn,
                       (char *)args + (size_t)i * stride);
    for (int i = 0; i < nt; i++)
        pthread_join(tids[i], NULL);
}

/* ========================================================================= */
/* §5  Thread functions                                                      */
/* ========================================================================= */

/* A — infinite hashmap per thread */
static void *tfn_A(void *arg)
{
    targ_hm_t *t = (targ_hm_t *)arg;
    pin_thread_to_core(t->c.thread_id);
    pthread_barrier_wait(t->c.barrier);
    t->c.t_start = now_s();

    for (size_t i = 0; i < t->c.n; i++)
        hashmap_aggregator_reduce(t->agg, t->c.data[i].key, t->c.data[i].val);
    t->c.t_agg = now_s();

    kv_pair_t *buf =
        (kv_pair_t *)malloc(t->dump_cap * sizeof(kv_pair_t));
    int dumped = hashmap_aggregator_dump(t->agg, buf, t->dump_cap);
    t->c.out_len     = (size_t)dumped;
    t->c.out_buf     = buf;          /* ownership transferred; wrapper frees */
    t->c.out_buf_len = (size_t)dumped;
    t->c.t_end = now_s();
    return NULL;
}

/* B — fixed hashmap, reject new entries when full */
static void *tfn_B(void *arg)
{
    targ_hm_t *t = (targ_hm_t *)arg;
    pin_thread_to_core(t->c.thread_id);
    /*
     * out_buf holds: rejected new-key inputs (forwarded verbatim) + final dump.
     * Worst case: all t->c.n entries are rejected — allocate t->c.n.
     */
    kv_pair_t *out_buf =
        (kv_pair_t *)malloc(t->c.n * sizeof(kv_pair_t));
    size_t out_pos = 0;

    pthread_barrier_wait(t->c.barrier);
    t->c.t_start = now_s();

    size_t out_len = 0;
    for (size_t i = 0; i < t->c.n; i++) {
        kv_pair_t rv =
            hashmap_aggregator_reduce(t->agg, t->c.data[i].key, t->c.data[i].val);
        if (rv.key >= 0) {
            out_buf[out_pos++] = t->c.data[i];  /* rejected — forward to reducer */
            out_len++;
        }
    }
    t->c.t_agg = now_s();

    int dumped = hashmap_aggregator_dump(t->agg, out_buf + out_pos,
                                         t->c.n - out_pos);
    out_len  += (size_t)dumped;
    out_pos  += (size_t)dumped;
    t->c.out_len     = out_len;
    t->c.out_buf     = out_buf;
    t->c.out_buf_len = out_pos;
    t->c.t_end       = now_s();
    return NULL;
}

/* C — fixed hashmap, dump & swap when full */
static void *tfn_C(void *arg)
{
    targ_hm_c_t *t = (targ_hm_c_t *)arg;
    pin_thread_to_core(t->c.thread_id);
    hashmap_aggregator_t *agg =
        hashmap_aggregator_init(t->num_buckets, t->max_entries, add_fn);
    kv_pair_t *tmp =
        (kv_pair_t *)malloc((size_t)t->max_entries * sizeof(kv_pair_t));
    /* out_buf collects all intermediate + final dumps for the reducer. */
    kv_pair_t *out_buf =
        (kv_pair_t *)malloc(t->c.n * sizeof(kv_pair_t));
    size_t out_pos = 0;

    pthread_barrier_wait(t->c.barrier);
    t->c.t_start = now_s();

    size_t out_len = 0;
    int    swaps   = 0;
    for (size_t i = 0; i < t->c.n; i++) {
        if (hashmap_aggregator_size(agg) >= t->max_entries) {
            int d = hashmap_aggregator_dump(agg, tmp, t->max_entries);
            memcpy(out_buf + out_pos, tmp, (size_t)d * sizeof(kv_pair_t));
            out_pos  += (size_t)d;
            out_len  += (size_t)d;
            hashmap_aggregator_destroy(agg);
            agg = hashmap_aggregator_init(t->num_buckets, t->max_entries, add_fn);
            swaps++;
        }
        hashmap_aggregator_reduce(agg, t->c.data[i].key, t->c.data[i].val);
    }
    t->c.t_agg = now_s();

    int fd = hashmap_aggregator_dump(agg, tmp, t->max_entries);
    memcpy(out_buf + out_pos, tmp, (size_t)fd * sizeof(kv_pair_t));
    out_pos += (size_t)fd;
    out_len += (size_t)fd;
    free(tmp);
    hashmap_aggregator_destroy(agg);
    t->c.out_len     = out_len;
    t->c.out_buf     = out_buf;
    t->c.out_buf_len = out_pos;
    t->c.swaps       = swaps;
    t->c.t_end       = now_s();
    return NULL;
}

/* D — array aggregator, no CMS, FIFO eviction */
static void *tfn_D(void *arg)
{
    targ_arr_t *t = (targ_arr_t *)arg;
    pin_thread_to_core(t->c.thread_id);
    /* out_buf collects evictions + final dump for the reducer. */
    kv_pair_t *out_buf =
        (kv_pair_t *)malloc(t->c.n * sizeof(kv_pair_t));
    size_t out_pos = 0;

    pthread_barrier_wait(t->c.barrier);
    t->c.t_start = now_s();

    size_t out_len = 0;
    for (size_t i = 0; i < t->c.n; i++) {
        kv_pair_t rv =
            array_aggregator_reduce(t->agg, t->c.data[i].key, t->c.data[i].val);
        if (rv.key >= 0) {
            out_buf[out_pos++] = rv;
            out_len++;
        }
    }
    t->c.t_agg = now_s();

    kv_pair_t *dump_buf =
        (kv_pair_t *)malloc((size_t)t->table_size * sizeof(kv_pair_t));
    int dumped = array_aggregator_dump_and_delete(t->agg, dump_buf, t->table_size);
    memcpy(out_buf + out_pos, dump_buf, (size_t)dumped * sizeof(kv_pair_t));
    out_pos  += (size_t)dumped;
    out_len  += (size_t)dumped;
    free(dump_buf);
    t->c.out_len     = out_len;
    t->c.out_buf     = out_buf;
    t->c.out_buf_len = out_pos;
    t->c.t_end       = now_s();
    return NULL;
}

/* E — array aggregator, private CMS-based eviction */
static void *tfn_E(void *arg)
{
    targ_arr_t *t = (targ_arr_t *)arg;
    pin_thread_to_core(t->c.thread_id);
    kv_pair_t *out_buf =
        (kv_pair_t *)malloc(t->c.n * sizeof(kv_pair_t));
    size_t out_pos = 0;

    pthread_barrier_wait(t->c.barrier);
    t->c.t_start = now_s();

    size_t out_len = 0;
    for (size_t i = 0; i < t->c.n; i++) {
        kv_pair_t rv =
            array_aggregator_reduce_with_eviction(t->agg, t->c.data[i].key,
                                                  t->c.data[i].val);
        if (rv.key >= 0) {
            out_buf[out_pos++] = rv;
            out_len++;
        }
    }
    t->c.t_agg = now_s();

    kv_pair_t *dump_buf =
        (kv_pair_t *)malloc((size_t)t->table_size * sizeof(kv_pair_t));
    int dumped = array_aggregator_dump_and_delete(t->agg, dump_buf, t->table_size);
    memcpy(out_buf + out_pos, dump_buf, (size_t)dumped * sizeof(kv_pair_t));
    out_pos  += (size_t)dumped;
    out_len  += (size_t)dumped;
    free(dump_buf);
    t->c.out_len     = out_len;
    t->c.out_buf     = out_buf;
    t->c.out_buf_len = out_pos;
    t->c.t_end       = now_s();
    return NULL;
}

/* F — array aggregator, shared global atomic CMS */
static void *tfn_F(void *arg)
{
    targ_shared_t *t = (targ_shared_t *)arg;
    pin_thread_to_core(t->c.thread_id);
    kv_pair_t *out_buf =
        (kv_pair_t *)malloc(t->c.n * sizeof(kv_pair_t));
    size_t out_pos = 0;

    pthread_barrier_wait(t->c.barrier);
    t->c.t_start = now_s();

    size_t out_len = 0;
    for (size_t i = 0; i < t->c.n; i++) {
        kv_pair_t rv =
            array_aggregator_shared_reduce_with_eviction(t->agg,
                                                         t->c.data[i].key,
                                                         t->c.data[i].val);
        if (rv.key >= 0) {
            out_buf[out_pos++] = rv;
            out_len++;
        }
    }
    t->c.t_agg = now_s();

    kv_pair_t *dump_buf =
        (kv_pair_t *)malloc((size_t)t->table_size * sizeof(kv_pair_t));
    int dumped = array_aggregator_shared_dump_and_delete(t->agg, dump_buf, t->table_size);
    memcpy(out_buf + out_pos, dump_buf, (size_t)dumped * sizeof(kv_pair_t));
    out_pos  += (size_t)dumped;
    out_len  += (size_t)dumped;
    free(dump_buf);
    t->c.out_len     = out_len;
    t->c.out_buf     = out_buf;
    t->c.out_buf_len = out_pos;
    t->c.t_end       = now_s();
    return NULL;
}

/* ========================================================================= */
/* §5b  Reducer thread infrastructure (Phase 2)                              */
/* ========================================================================= */

typedef struct {
    const kv_pair_t *partial;
    size_t                  len;
    double                  reduce_time;
    size_t                  final_unique;
} reducer_targ_t;

static void *tfn_reducer(void *arg)
{
    reducer_targ_t *r = (reducer_targ_t *)arg;
    pin_thread_to_core(NUM_THREADS);
    r->final_unique = run_reducer(r->partial, r->len, &r->reduce_time);
    return NULL;
}

/*
 * Collect all per-thread out_bufs into a single combined buffer, spawn ONE
 * reducer thread (Phase 2), join it, then free per-thread buffers.
 * args/nt/stride use the same layout as launch_and_join / collect().
 */
static void run_reducer_phase(void *args, int nt, size_t stride,
                               double *reduce_time, size_t *final_unique)
{
    size_t total = 0;
    for (int i = 0; i < nt; i++) {
        const tcommon_t *c =
            (const tcommon_t *)((const char *)args + (size_t)i * stride);
        total += c->out_buf_len;
    }

    kv_pair_t *combined = (kv_pair_t *)malloc(
        (total > 0 ? total : 1) * sizeof(kv_pair_t));
    size_t pos = 0;
    for (int i = 0; i < nt; i++) {
        tcommon_t *c = (tcommon_t *)((char *)args + (size_t)i * stride);
        if (c->out_buf_len > 0 && c->out_buf)
            memcpy(combined + pos, c->out_buf,
                   c->out_buf_len * sizeof(kv_pair_t));
        pos += c->out_buf_len;
        free(c->out_buf);
        c->out_buf = NULL;
    }

    reducer_targ_t rarg = { combined, total, 0.0, 0 };
    pthread_t rtid;
    pthread_create(&rtid, NULL, tfn_reducer, &rarg);
    pthread_join(rtid, NULL);
    free(combined);

    *reduce_time  = rarg.reduce_time;
    *final_unique = rarg.final_unique;
}

/* ========================================================================= */
/* §6  Baseline wrappers                                                     */
/* ========================================================================= */

static bench_result_t baseline_mt_A(const kv_pair_t *data, size_t n)
{
    int nt = NUM_THREADS;
    pthread_barrier_t barrier;
    pthread_barrier_init(&barrier, NULL, nt);

    targ_hm_t *args = (targ_hm_t *)calloc(nt, sizeof(targ_hm_t));
    pthread_t  *tids = (pthread_t *)malloc(nt * sizeof(pthread_t));
    size_t chunk = n / (size_t)nt;

    for (int i = 0; i < nt; i++) {
        args[i].c.data      = data + (size_t)i * chunk;
        args[i].c.n         = (i == nt - 1) ? n - (size_t)i * chunk : chunk;
        args[i].c.barrier   = &barrier;
        args[i].c.thread_id = i;
        args[i].agg         = hashmap_aggregator_init(g_hm_buckets, g_hm_cap_entries,
                                                    add_fn);
        args[i].dump_cap  = (size_t)g_hm_cap_entries;
    }

    /* Phase 1: all mapper threads */
    launch_and_join(tids, nt, tfn_A, args, sizeof(targ_hm_t));
    bench_result_t r = collect(args, nt, sizeof(targ_hm_t));
    r.mem_bytes = HM_MEM(g_hm_buckets, g_hm_cap_entries) * (size_t)nt;

    /* Phase 2: single reducer thread */
    run_reducer_phase(args, nt, sizeof(targ_hm_t), &r.reduce_time, &r.final_unique);

    for (int i = 0; i < nt; i++) hashmap_aggregator_destroy(args[i].agg);
    free(args); free(tids);
    pthread_barrier_destroy(&barrier);
    return r;
}

static bench_result_t baseline_mt_B(const kv_pair_t *data, size_t n)
{
    int nt = NUM_THREADS;
    pthread_barrier_t barrier;
    pthread_barrier_init(&barrier, NULL, nt);

    targ_hm_t *args = (targ_hm_t *)calloc(nt, sizeof(targ_hm_t));
    pthread_t  *tids = (pthread_t *)malloc(nt * sizeof(pthread_t));
    size_t chunk = n / (size_t)nt;

    for (int i = 0; i < nt; i++) {
        args[i].c.data      = data + (size_t)i * chunk;
        args[i].c.n         = (i == nt - 1) ? n - (size_t)i * chunk : chunk;
        args[i].c.barrier   = &barrier;
        args[i].c.thread_id = i;
        args[i].agg         = hashmap_aggregator_init(g_hm_buckets, g_hm_max_entries,
                                                      add_fn);
        args[i].max_entries = g_hm_max_entries;
        args[i].dump_cap    = (size_t)g_hm_max_entries;
    }

    /* Phase 1 */
    launch_and_join(tids, nt, tfn_B, args, sizeof(targ_hm_t));
    bench_result_t r = collect(args, nt, sizeof(targ_hm_t));
    r.mem_bytes = HM_MEM(g_hm_buckets, g_hm_max_entries) * (size_t)nt;

    /* Phase 2 */
    run_reducer_phase(args, nt, sizeof(targ_hm_t), &r.reduce_time, &r.final_unique);

    for (int i = 0; i < nt; i++) hashmap_aggregator_destroy(args[i].agg);
    free(args); free(tids);
    pthread_barrier_destroy(&barrier);
    return r;
}

static bench_result_t baseline_mt_C(const kv_pair_t *data, size_t n)
{
    int nt = NUM_THREADS;
    pthread_barrier_t barrier;
    pthread_barrier_init(&barrier, NULL, nt);

    targ_hm_c_t *args = (targ_hm_c_t *)calloc(nt, sizeof(targ_hm_c_t));
    pthread_t   *tids = (pthread_t *)malloc(nt * sizeof(pthread_t));
    size_t chunk = n / (size_t)nt;

    for (int i = 0; i < nt; i++) {
        args[i].c.data      = data + (size_t)i * chunk;
        args[i].c.n         = (i == nt - 1) ? n - (size_t)i * chunk : chunk;
        args[i].c.barrier   = &barrier;
        args[i].c.thread_id = i;
        args[i].num_buckets = g_hm_buckets;
        args[i].max_entries = g_hm_max_entries;
    }

    /* Phase 1 */
    launch_and_join(tids, nt, tfn_C, args, sizeof(targ_hm_c_t));
    bench_result_t r = collect(args, nt, sizeof(targ_hm_c_t));
    r.mem_bytes = HM_MEM(g_hm_buckets, g_hm_max_entries) * (size_t)nt;

    /* Phase 2 */
    run_reducer_phase(args, nt, sizeof(targ_hm_c_t), &r.reduce_time, &r.final_unique);

    free(args); free(tids);
    pthread_barrier_destroy(&barrier);
    return r;
}

static bench_result_t baseline_mt_D(const kv_pair_t *data, size_t n)
{
    int nt = NUM_THREADS;
    pthread_barrier_t barrier;
    pthread_barrier_init(&barrier, NULL, nt);

    targ_arr_t *args = (targ_arr_t *)calloc(nt, sizeof(targ_arr_t));
    pthread_t  *tids = (pthread_t *)malloc(nt * sizeof(pthread_t));
    size_t chunk = n / (size_t)nt;

    for (int i = 0; i < nt; i++) {
        args[i].c.data     = data + (size_t)i * chunk;
        args[i].c.n        = (i == nt - 1) ? n - (size_t)i * chunk : chunk;
        args[i].c.barrier  = &barrier;
        args[i].c.thread_id = i;
        args[i].agg        = array_aggregator_init(g_d_table_size, 0, 0, 0,
                                                   add_fn, 0, 1);
        args[i].table_size = g_d_table_size;
    }

    /* Phase 1 */
    launch_and_join(tids, nt, tfn_D, args, sizeof(targ_arr_t));
    bench_result_t r = collect(args, nt, sizeof(targ_arr_t));
    r.mem_bytes = ARR_MEM(g_d_table_size) * (size_t)nt;

    /* Phase 2 */
    run_reducer_phase(args, nt, sizeof(targ_arr_t), &r.reduce_time, &r.final_unique);

    for (int i = 0; i < nt; i++) array_aggregator_destroy(args[i].agg);
    free(args); free(tids);
    pthread_barrier_destroy(&barrier);
    return r;
}

static bench_result_t baseline_mt_E(const kv_pair_t *data, size_t n)
{
    int nt = NUM_THREADS;
    pthread_barrier_t barrier;
    pthread_barrier_init(&barrier, NULL, nt);

    targ_arr_t *args = (targ_arr_t *)calloc(nt, sizeof(targ_arr_t));
    pthread_t  *tids = (pthread_t *)malloc(nt * sizeof(pthread_t));
    size_t chunk = n / (size_t)nt;

    for (int i = 0; i < nt; i++) {
        args[i].c.data     = data + (size_t)i * chunk;
        args[i].c.n        = (i == nt - 1) ? n - (size_t)i * chunk : chunk;
        args[i].c.barrier  = &barrier;
        args[i].c.thread_id = i;
        args[i].agg        = array_aggregator_init(g_e_table_size, CMS_DEPTH,
                                                   g_e_cms_width, CMS_AGING_INTERVAL,
                                                   add_fn, 1, CMS_EST_INTERVAL);
        args[i].table_size = g_e_table_size;
    }

    /* Phase 1 */
    launch_and_join(tids, nt, tfn_E, args, sizeof(targ_arr_t));
    bench_result_t r = collect(args, nt, sizeof(targ_arr_t));
    r.mem_bytes = (ARR_MEM(g_e_table_size) + CMS_MEM(CMS_DEPTH, g_e_cms_width))
                  * (size_t)nt;

    /* Phase 2 */
    run_reducer_phase(args, nt, sizeof(targ_arr_t), &r.reduce_time, &r.final_unique);

    for (int i = 0; i < nt; i++) array_aggregator_destroy(args[i].agg);
    free(args); free(tids);
    pthread_barrier_destroy(&barrier);
    return r;
}

static bench_result_t baseline_mt_F(const kv_pair_t *data, size_t n)
{
    int nt = NUM_THREADS;
    pthread_barrier_t barrier;
    pthread_barrier_init(&barrier, NULL, nt);

    atomic_cms_t *cms = atomic_cms_create(F_CMS_DEPTH, g_f_cms_width,
                                           F_CMS_AGING_INTERVAL);

    targ_shared_t *args = (targ_shared_t *)calloc(nt, sizeof(targ_shared_t));
    pthread_t     *tids = (pthread_t *)malloc(nt * sizeof(pthread_t));
    size_t chunk = n / (size_t)nt;

    for (int i = 0; i < nt; i++) {
        args[i].c.data     = data + (size_t)i * chunk;
        args[i].c.n        = (i == nt - 1) ? n - (size_t)i * chunk : chunk;
        args[i].c.barrier  = &barrier;
        args[i].c.thread_id = i;
        args[i].agg        = array_aggregator_shared_init(g_d_table_size, add_fn,
                                                          cms, F_EST_INTERVAL);
        args[i].table_size = g_d_table_size;
    }

    /* Phase 1 */
    launch_and_join(tids, nt, tfn_F, args, sizeof(targ_shared_t));
    bench_result_t r = collect(args, nt, sizeof(targ_shared_t));
    r.mem_bytes = SHARED_ARR_MEM(g_d_table_size) * (size_t)nt
                  + ATOMIC_CMS_MEM(F_CMS_DEPTH, g_f_cms_width);

    /* Phase 2 */
    run_reducer_phase(args, nt, sizeof(targ_shared_t), &r.reduce_time, &r.final_unique);

    for (int i = 0; i < nt; i++) array_aggregator_shared_destroy(args[i].agg);
    free(args); free(tids);
    atomic_cms_destroy(cms);
    pthread_barrier_destroy(&barrier);
    return r;
}

/* ========================================================================= */
/* §7  Experiment runner                                                     */
/* ========================================================================= */

static void run_experiment_mt(const kv_pair_t *data, size_t n,
                               size_t truly_unique, const char *distro_label)
{
    bench_result_t res[6];

    res[0] = baseline_mt_A(data, n);
    res[1] = baseline_mt_B(data, n);
    res[2] = baseline_mt_C(data, n);
    res[3] = baseline_mt_D(data, n);
    res[4] = baseline_mt_E(data, n);
    res[5] = baseline_mt_F(data, n);

    /* Baseline A's MT output is the normalisation reference (best achievable
     * with independent per-thread aggregation, no cross-thread dedup). */
    size_t ideal_out = res[0].out_len;
    size_t ideal_compression = (n > ideal_out) ? (n - ideal_out) : 0;

    double input_bytes = (double)n * sizeof(kv_pair_t);

    static const char *labels[] = {
        "A  (infinite hashmap)         ",
        "B  (hashmap, reject when full) ",
        "C  (hashmap, swap when full)   ",
        "D  (array, FIFO, no CMS)       ",
        "E  (array, private CMS)        ",
        "F  (array, shared atomic CMS)  ",
    };

    LOG_PERF("\n  %-38s  %12s  %10s  %10s  %10s  %10s  %10s\n",
           "Baseline", "Total KB", "Agg GB/s", "Out GB/s", "Agg Rate",
           "Net I/O (s)", "JCT (s)");
    LOG_PERF("  %-38s  %12s  %10s  %10s  %10s  %10s  %10s\n",
           "--------", "--------", "--------", "--------", "--------",
           "-----------", "-------");

    for (int i = 0; i < 6; i++) {
        double agg_gbps  = (res[i].agg_time > 0)
            ? input_bytes / res[i].agg_time / 1e9 : 0.0;
        double total_t   = res[i].agg_time + res[i].dump_time;
        double out_bytes = (double)res[i].out_len * sizeof(kv_pair_t);
        double out_gbps  = (total_t > 0) ? out_bytes / total_t / 1e9 : 0.0;

        /* Network I/O time: serialize phase-1 output over the link. */
        double net_io_time = out_bytes / (NETWORK_LINK_GBPS * 1e9);

        double jct = res[i].agg_time + res[i].dump_time
#if ENABLE_NETWORK_PENALTY
                   + net_io_time
#endif
                   + res[i].reduce_time;

        double agg_rate;
        if (i == 0) {
            agg_rate = 100.0;
        } else if (ideal_compression > 0) {
            size_t actual_comp = (n > res[i].out_len) ? (n - res[i].out_len) : 0;
            agg_rate = (double)actual_comp / (double)ideal_compression * 100.0;
            if (agg_rate < 0)   agg_rate = 0;
            if (agg_rate > 100) agg_rate = 100;
        } else {
            agg_rate = (res[i].out_len == ideal_out) ? 100.0 : 0.0;
        }

        LOG_PERF("  %-38s  %12.1f  %10.4f  %10.4f  %9.1f%%  %10.6f  %10.4f  [out: %zu, final: %zu]\n",
               labels[i],
               (double)res[i].mem_bytes / 1024.0,
               agg_gbps,
               out_gbps,
               agg_rate,
               net_io_time,
               jct,
               res[i].out_len,
               res[i].final_unique);
    }
    if (res[2].swaps > 0)
        LOG_PERF("  (C total swaps across all threads: %d)\n", res[2].swaps);

    LOG_INFO("\n  Input  : %zu entries  (%.2f MB raw)\n",
           n, input_bytes / 1e6);
    LOG_INFO("  Truly unique keys (global)   : %zu  (%.2f%%)\n",
           truly_unique,
           (1.0 - (double)truly_unique / (double)n) * 100.0);
    LOG_INFO("  MT-ideal unique (A output)   : %zu  (%.2f%% of input)\n",
           ideal_out,
           (double)ideal_out / (double)n * 100.0);
    LOG_INFO("  Note: Memory column = total across %d threads.\n", NUM_THREADS);
    LOG_INFO("  JCT = agg_time + dump_time + [net_io if penalty on] + reduce_time.\n");
    LOG_INFO("  Network penalty: %s  link: %.0f Gbps\n",
           ENABLE_NETWORK_PENALTY ? "ON" : "OFF", (double)NETWORK_LINK_GBPS);
    (void)distro_label;
}

/* ========================================================================= */
/* §8  Main                                                                  */
/* ========================================================================= */

int main(void)
{
    log_open(LOG_OUTPUT_FILE);
    set_log_level(LOG_LEVEL_PERF);

    compute_sizes();

    {
        int nprocs = (int)sysconf(_SC_NPROCESSORS_ONLN);
        if (nprocs < NUM_THREADS) {
            fprintf(stderr, "Error: need %d CPU cores for NUM_THREADS but only %d available\n",
                    NUM_THREADS, nprocs);
            return 1;
        }
    }

    LOG_INFO("================================================================\n");
    LOG_INFO("  Multi-threaded Aggregator Benchmark\n");
    LOG_INFO("================================================================\n");
    LOG_INFO("  NUM_THREADS      = %d\n",   NUM_THREADS);
    LOG_INFO("  TOTAL_ENTRIES    = %u\n",   TOTAL_ENTRIES);
    LOG_INFO("  DISTINCT_KEYS    = %d\n",   DISTINCT_KEYS);
    LOG_INFO("  UNIFORM_MODE     = %d\n",   UNIFORM_MODE);
    LOG_INFO("  ZIPF_ALPHA       = %.2f\n", ZIPF_ALPHA);
    LOG_INFO("  ZIPF_ORDER_MODE  = %d\n",   ZIPF_ORDER_MODE);
#if USE_MAX_AGGREGATOR_SIZE
    LOG_INFO("  AUTO SIZE (max %u bytes per instance)\n", MAX_AGGREGATOR_SIZE);
#else
    LOG_INFO("  MANUAL SIZE (macros)\n");
#endif
    LOG_INFO("  E CMS  d=%d  w=%d  interval=%d  aging=%d\n",
           CMS_DEPTH, g_e_cms_width, CMS_EST_INTERVAL, CMS_AGING_INTERVAL);
    LOG_INFO("  F CMS  d=%d  w=%d  est_interval=%d  aging=%d  (shared, not budgeted)\n",
           F_CMS_DEPTH, g_f_cms_width, F_EST_INTERVAL, F_CMS_AGING_INTERVAL);
    LOG_INFO("  BENCH_REPEATS    = %d\n",   BENCH_REPEATS);
    LOG_INFO("  NETWORK_PENALTY  = %s  link=%.0f Gbps\n",
           ENABLE_NETWORK_PENALTY ? "ON" : "OFF", (double)NETWORK_LINK_GBPS);
    LOG_INFO("================================================================\n");
    LOG_INFO("  Per-instance sizes:\n");
    LOG_INFO("    A  hm buckets=%d  cap=%d  mem=%zu B\n",
           g_hm_buckets, g_hm_cap_entries,
           HM_MEM(g_hm_buckets, g_hm_cap_entries));
    LOG_INFO("    B/C hm buckets=%d  max=%d  mem=%zu B\n",
           g_hm_buckets, g_hm_max_entries,
           HM_MEM(g_hm_buckets, g_hm_max_entries));
    LOG_INFO("    D  table=%d  mem=%zu B\n",
           g_d_table_size, ARR_MEM(g_d_table_size));
    LOG_INFO("    E  table=%d  cms_w=%d  mem=%zu B\n",
           g_e_table_size, g_e_cms_width,
           ARR_MEM(g_e_table_size) + CMS_MEM(CMS_DEPTH, g_e_cms_width));
    LOG_INFO("    F  table=%d (=D)  shared_cms_w=%d  per-inst=%zu B  cms=%zu B\n",
           g_d_table_size, g_f_cms_width,
           SHARED_ARR_MEM(g_d_table_size),
           ATOMIC_CMS_MEM(F_CMS_DEPTH, g_f_cms_width));
    LOG_INFO("================================================================\n");

    srand(42);

    LOG_INFO("\nGenerating uniform data ...\n");
    int *uniform_key_pool = generate_key_pool(DISTINCT_KEYS);
    if (!uniform_key_pool) { LOG_ERRO("Key pool alloc failed\n"); return 1; }
    kv_pair_t *uniform_data =
        (kv_pair_t *)malloc(TOTAL_ENTRIES * sizeof(kv_pair_t));
    if (!uniform_data) { perror("malloc"); return 1; }
    int uniform_dist = generate_uniform_kv_pairs(
        uniform_data, TOTAL_ENTRIES, DISTINCT_KEYS, uniform_key_pool, UNIFORM_MODE);
    LOG_INFO("  Actual distinct keys: %d\n", uniform_dist);

    LOG_INFO("Generating Zipf data (alpha=%.2f, order=%d) ...\n",
           ZIPF_ALPHA, ZIPF_ORDER_MODE);
    int *zipf_key_pool = generate_key_pool(DISTINCT_KEYS);
    if (!zipf_key_pool) { LOG_ERRO("Key pool alloc failed\n"); return 1; }
    kv_pair_t *zipf_data =
        (kv_pair_t *)malloc(TOTAL_ENTRIES * sizeof(kv_pair_t));
    if (!zipf_data) { perror("malloc"); return 1; }
    int zipf_dist = generate_zipf_kv_pairs(
        zipf_data, TOTAL_ENTRIES, DISTINCT_KEYS, ZIPF_ALPHA, ZIPF_ORDER_MODE,
        zipf_key_pool);
    LOG_INFO("  Actual distinct ranks: %d\n", zipf_dist);

    LOG_INFO("\nCounting globally unique keys (uniform) ...\n");
    size_t uniform_unique = count_unique(uniform_data, TOTAL_ENTRIES);
    LOG_INFO("  Unique: %zu  (%.1f%% of pool)\n",
           uniform_unique, (double)uniform_unique / DISTINCT_KEYS * 100.0);

    LOG_INFO("Counting globally unique keys (Zipf) ...\n");
    size_t zipf_unique = count_unique(zipf_data, TOTAL_ENTRIES);
    LOG_INFO("  Unique: %zu  (%.1f%% of pool)\n",
           zipf_unique, (double)zipf_unique / DISTINCT_KEYS * 100.0);

    for (int rep = 0; rep < BENCH_REPEATS; rep++) {
        LOG_INFO("\n================================================================\n");
        LOG_INFO("  Run %d/%d  Distribution: Uniform\n", rep + 1, BENCH_REPEATS);
        LOG_INFO("================================================================\n");
        run_experiment_mt(uniform_data, TOTAL_ENTRIES, uniform_unique, "Uniform");

        LOG_INFO("\n================================================================\n");
        LOG_INFO("  Run %d/%d  Distribution: Zipf (alpha=%.2f)\n",
               rep + 1, BENCH_REPEATS, ZIPF_ALPHA);
        LOG_INFO("================================================================\n");
        run_experiment_mt(zipf_data, TOTAL_ENTRIES, zipf_unique, "Zipf");
    }

    free(uniform_data);   free(uniform_key_pool);
    free(zipf_data);      free(zipf_key_pool);

    LOG_INFO("\n================================================================\n");
    LOG_INFO("  Done. Results written to %s\n", LOG_OUTPUT_FILE);
    LOG_INFO("================================================================\n");

    log_close();
    return 0;
}
