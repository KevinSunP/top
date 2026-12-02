/* ========================================================================= */
/* benchmark.c — Performance comparison of aggregation strategies            */
/* ========================================================================= */
/*
 * Five baselines:
 *   A  Infinitely large hashmap (ideal, full aggregation)
 *   B  Fixed-size hashmap, reject new entries when full
 *   C  Fixed-size hashmap, dump & swap to a new one when full
 *   D  Array aggregator, no CMS, FIFO eviction
 *   E  Array aggregator, with CMS-based eviction
 *
 * Two data distributions:
 *   Uniform  — keys drawn uniformly from the key pool
 *   Zipf     — keys drawn from Zipf(alpha) over the key pool
 *
 * Metrics per baseline:
 *   Memory usage       — resident memory of the aggregator(s)
 *   Aggregation speed   — input data size / aggregation wall time  (GB/s)
 *   Output speed        — result data size / (agg + dump time)     (GB/s)
 *   Aggregation rate    — actual compression / ideal compression * 100%
 */

/* ========================================================================= */
/* §1  CONFIGURABLE PARAMETERS                                               */
/* ========================================================================= */

/* --- Data generation --- */
#ifndef TOTAL_ENTRIES
#define TOTAL_ENTRIES       10000000U    /* total (key, 1) pairs to process   */
#endif
#ifndef DISTINCT_KEYS
#define DISTINCT_KEYS       524288      /* distinct keys in the key pool      */
#endif

/* Uniform distribution */
#ifndef UNIFORM_MODE
#define UNIFORM_MODE        0           /* 0=random sampling, 1=cyclic       */
#endif

/* Zipf distribution */
#ifndef ZIPF_ALPHA
#define ZIPF_ALPHA          1.0         /* skewness; larger = more skewed    */
#endif
#ifndef ZIPF_ORDER_MODE
#define ZIPF_ORDER_MODE     0           /* 0=random, 1=high→low, 2=low→high  */
#endif

/* --- Aggregator capacity (manual mode) --- */
/* These are used when USE_MAX_AGGREGATOR_SIZE == 0. */
#ifndef HASHMAP_BUCKETS
#define HASHMAP_BUCKETS     1021      /* hash buckets (prime)              */
#endif
#ifndef HASHMAP_MAX_ENTRIES
#define HASHMAP_MAX_ENTRIES 15859       /* max entries before "full" (B/C)    */
#endif
#ifndef D_TABLE_SIZE
#define D_TABLE_SIZE        16369       /* array slots, baseline D (prime)    */
#endif
#ifndef E_TABLE_SIZE
#define E_TABLE_SIZE        16369       /* array slots, baseline E (prime)    */
#endif

/* --- CMS (Baseline E only) --- */
#ifndef CMS_DEPTH
#define CMS_DEPTH           2           /* number of rows / hash functions   */
#endif
#ifndef CMS_WIDTH
#define CMS_WIDTH           32768       /* counters per row                  */
#endif
#ifndef CMS_EST_INTERVAL
#define CMS_EST_INTERVAL    10           /* update CMS every N operations     */
#endif
#ifndef CMS_AGING_INTERVAL
#define CMS_AGING_INTERVAL  0           /* halve counters every N ops; 0=off */
#endif

/* --- Fixed-size auto mode --- */
/* When USE_MAX_AGGREGATOR_SIZE == 1, all baselines (B–E) are capped at
 * MAX_AGGREGATOR_SIZE bytes.  The program computes the largest suitable
 * sizes (hash sizes rounded to primes) automatically.
 *
 * B/C: target load factor 0.5 → entries = (SIZE - hm_agg) / 32,
 *      buckets = next prime(2×entries), capped to SIZE.
 * A:   same bucket count as B/C (fair hash comparison),
 *      entries = DISTINCT_KEYS (infinite capacity baseline).
 * D:   table_size = largest prime ≤ (SIZE - arr_agg) / sizeof(slot).
 * E:   CMS_DEPTH fixed to 2; CMS_WIDTH and table_size computed so that
 *      CMS_MEMORY / (TABLE_MEMORY + CMS_MEMORY) = AUTO_CMS_RATIO.
 */
#ifndef USE_MAX_AGGREGATOR_SIZE
#define USE_MAX_AGGREGATOR_SIZE 1
#endif
#ifndef MAX_AGGREGATOR_SIZE
#define MAX_AGGREGATOR_SIZE     (128 * 1024U)   /* 256 KB                        */
#endif
/* Fraction of baseline E's total memory (table + CMS) that goes to CMS counters.
 * Range 0.0–1.0, e.g. 0.25 means 25 % of E's budget is CMS. */
#ifndef AUTO_CMS_RATIO
#define AUTO_CMS_RATIO          0.2
#endif

/* --- Benchmark --- */
#ifndef BENCH_REPEATS
#define BENCH_REPEATS       1           /* independent runs, reported avg    */
#endif

/* --- Output --- */
#ifndef LOG_OUTPUT_FILE
#define LOG_OUTPUT_FILE     "benchmark_results.log"
#endif

/* --- Network transport penalty ---
 * When ENABLE_NETWORK_PENALTY == 1, the phase-1 output (out_len kv pairs) is
 * assumed to travel over a link of NETWORK_LINK_GBPS Gbps before the reducer
 * can start.  The transfer time is added to JCT.  The "Net I/O (s)" column is
 * always printed so the cost is visible regardless of the switch. */
#ifndef ENABLE_NETWORK_PENALTY
#define ENABLE_NETWORK_PENALTY  0
#endif
#ifndef NETWORK_LINK_GBPS
#define NETWORK_LINK_GBPS       100.0   /* link bandwidth in Gbps */
#endif

/* ========================================================================= */
/* §2  Includes                                                              */
/* ========================================================================= */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#include <time.h>

#include <log/log.h>
#include <kv_pair/kv_pair.h>
#define ARRAY_AGGREGATOR_KV_PAIR
#include <aggregator/kv_generator.h>
#include <aggregator/array_aggregator.h>
#include <aggregator/hashmap_aggregator.h>

/* Local structs mirroring aggregator internals for memory accounting.
 * Each mirrors the exact layout in the corresponding aggregator .c file. */
typedef struct _hentry {
    int key;
    int val;
    struct _hentry *next;
} hentry_t;

/* Mirror of struct hashmap_aggregator { int×3, fn*, entry_t**, mutex } */
typedef struct {
    int num_buckets;
    int max_entries;
    int count;
    int (*reduce_fn)(int, int);
    hentry_t **buckets;
    pthread_mutex_t lock;
} hm_agg_t;

typedef struct {
    int key;
    int val;
    bool occupied;
} aslot_t;

/* Mirror of cms_t { int depth, int width, uint8_t* counters } */
typedef struct {
    int depth;
    int width;
    uint8_t *counters;
} cms_hdr_t;

/* Mirror of struct array_aggregator { int×5, slot_t*, cms_t*, fn*, int×2, mutex } */
typedef struct {
    int table_size;
    aslot_t *table;
    cms_hdr_t *cms;
    int aging_interval;
    int estimate_interval;
    int (*reduce_fn)(int, int);
    int insert_count;
    int cms_update_count;
    pthread_mutex_t lock;
} arr_agg_t;

/* Memory accounting macros (used at compile time for sizeof, runtime for values). */
#define HM_MEM(buckets, max_entries) \
    (sizeof(hm_agg_t) \
     + (buckets) * sizeof(hentry_t *) \
     + (max_entries) * sizeof(hentry_t))

#define ARR_MEM(table_size) \
    (sizeof(arr_agg_t) \
     + (table_size) * sizeof(aslot_t))

#define CMS_MEM(depth, width) \
    (sizeof(cms_hdr_t) \
     + (size_t)(depth) * (width) * sizeof(uint8_t))

/* ========================================================================= */
/* §2b Auto-size computation (USE_MAX_AGGREGATOR_SIZE mode)                  */
/* ========================================================================= */

#if USE_MAX_AGGREGATOR_SIZE

/* Simple trial-division primality test (sufficient for our range). */
static int is_prime(unsigned int n)
{
    if (n < 2) return 0;
    if (n < 4) return 1;
    if (n % 2 == 0 || n % 3 == 0) return 0;
    for (unsigned int i = 6; i * i <= n; i += 6) {
        if (n % (i - 1) == 0) return 0;
        if (n % (i + 1) == 0) return 0;
    }
    return 1;
}

/* Largest prime <= n. */
static unsigned int prev_prime(unsigned int n)
{
    while (n > 1 && !is_prime(n)) n--;
    return n;
}

#endif

/* Runtime-sized parameters, populated in main() when USE_MAX_AGGREGATOR_SIZE=1.
 * When USE_MAX_AGGREGATOR_SIZE=0 these mirror the compile-time macros. */
static int g_hm_buckets;
static int g_hm_max_entries;   /* B/C */
static int g_hm_cap_entries;   /* A: max entries (= DISTINCT_KEYS when manual) */
static int g_d_table_size;
static int g_e_table_size;
static int g_e_cms_width;   /* computed in auto mode, CMS_WIDTH in manual */

static void compute_sizes(void)
{
#if USE_MAX_AGGREGATOR_SIZE
    unsigned int max_sz = MAX_AGGREGATOR_SIZE;

    /* B/C first: target load factor 0.5 → buckets ≈ 2×entries.
     * budget = hm_agg_t + buckets*8 + entries*16
     *        = hm_agg_t + 2*entries*8 + entries*16
     *        = hm_agg_t + 32*entries  → entries = (budget - hm_agg) / 32 */
    size_t hm_overhead = sizeof(hm_agg_t);
    unsigned int e_raw = (max_sz - hm_overhead) / 32;
    g_hm_max_entries = (int)prev_prime(e_raw);
    g_hm_buckets = (int)prev_prime(2 * e_raw);

    /* A: same bucket count as B/C (fair hash distribution),
     * but cap_entries = DISTINCT_KEYS (infinite capacity). */
    g_hm_cap_entries = DISTINCT_KEYS;

    /* D: pure array, no CMS. */
    size_t d_data = sizeof(arr_agg_t);
    if (d_data < max_sz) {
        unsigned int raw = (max_sz - d_data) / sizeof(aslot_t);
        g_d_table_size = (int)prev_prime(raw);
    } else {
        g_d_table_size = 2;
    }

    /* E: array + CMS. CMS_DEPTH fixed to 2.
     * AUTO_CMS_RATIO = cms_bytes / (table_bytes + cms_bytes).
     *   avail = budget - overhead
     *   cms_bytes   = avail * AUTO_CMS_RATIO
     *   table_bytes = avail - cms_bytes
     *   table_size  = table_bytes / sizeof(aslot_t), prime-rounded
     *   cms_width   = cms_bytes / CMS_DEPTH */
    {
        size_t overhead = sizeof(arr_agg_t) + sizeof(cms_hdr_t);
        unsigned int auto_depth = 2;
        if (overhead < max_sz) {
            unsigned int avail = max_sz - overhead;
            unsigned int cms_bytes = (unsigned int)(avail * AUTO_CMS_RATIO);
            unsigned int table_bytes = avail - cms_bytes;
            g_e_table_size = (int)prev_prime(table_bytes / sizeof(aslot_t));
            g_e_cms_width  = (int)(cms_bytes / auto_depth);
        } else {
            g_e_table_size = 2;
            g_e_cms_width  = 1;
        }
    }
#else
    g_hm_buckets      = HASHMAP_BUCKETS;
    g_hm_max_entries  = HASHMAP_MAX_ENTRIES;
    g_hm_cap_entries  = DISTINCT_KEYS;
    g_d_table_size    = D_TABLE_SIZE;
    g_e_table_size    = E_TABLE_SIZE;
    g_e_cms_width     = CMS_WIDTH;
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

/* radix sort 32-bit keys, return number of distinct values */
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
    for (size_t i = 1; i < n; i++)
        if (keys[i] != keys[i - 1]) u++;

    free(keys); free(buf); free(cnt);
    return u;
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
        hashmap_aggregator_init(g_hm_buckets, 0 /* unlimited */, add_fn);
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

/* ========================================================================= */
/* §4  Baseline experiments                                                  */
/* ========================================================================= */
/* Each returns result_len, fills *agg_mem (bytes), *agg_time, *dump_time,  */
/* *reduce_time (single-reducer pass), and *final_unique (fully-reduced cnt).*/
/* ========================================================================= */

/* ------------------------------------------------------------------ */
/* A — infinite hashmap (no max_entries)                               */
/* ------------------------------------------------------------------ */
static size_t baseline_A(const kv_pair_t *data, size_t n,
                         size_t *agg_mem, double *agg_time, double *dump_time,
                         double *reduce_time, size_t *final_unique)
{
    size_t res_len = 0;
    hashmap_aggregator_t *agg =
        hashmap_aggregator_init(g_hm_buckets, g_hm_cap_entries, add_fn);

    double t0 = now_s();
    for (size_t i = 0; i < n; i++)
        hashmap_aggregator_reduce(agg, data[i].key, data[i].val);
    double t1 = now_s();

    kv_pair_t *buf = (kv_pair_t *)malloc(n * sizeof(kv_pair_t));
    double t2 = now_s();
    int dumped = hashmap_aggregator_dump(agg, buf, n);
    double t3 = now_s();
    res_len = (size_t)dumped;

    *agg_mem = HM_MEM(g_hm_buckets, g_hm_cap_entries);
    *agg_time = t1 - t0;
    *dump_time = t3 - t2;

    *final_unique = run_reducer(buf, res_len, reduce_time);
    free(buf);

    hashmap_aggregator_destroy(agg);
    return res_len;
}

/* ------------------------------------------------------------------ */
/* B — fixed hashmap, reject new entries when full                     */
/* ------------------------------------------------------------------ */
static size_t baseline_B(const kv_pair_t *data, size_t n,
                         size_t *agg_mem, double *agg_time, double *dump_time,
                         double *reduce_time, size_t *final_unique)
{
    size_t res_len = 0;
    hashmap_aggregator_t *agg =
        hashmap_aggregator_init(g_hm_buckets, g_hm_max_entries, add_fn);

    /*
     * out_buf collects: rejected new-key inputs (forwarded verbatim) + final
     * hashmap dump.  Both must reach the reducer so no unique key is lost.
     * Worst case: all n entries are rejected, so allocate n.
     */
    kv_pair_t *out_buf = (kv_pair_t *)malloc(n * sizeof(kv_pair_t));
    size_t out_pos = 0;

    double t0 = now_s();
    for (size_t i = 0; i < n; i++) {
        kv_pair_t rv =
            hashmap_aggregator_reduce(agg, data[i].key, data[i].val);
        if (rv.key >= 0) {
            out_buf[out_pos++] = data[i];   /* rejected new key — forward to reducer */
            res_len++;
        }
    }
    double t1 = now_s();

    double t2 = now_s();
    int dumped = hashmap_aggregator_dump(agg, out_buf + out_pos, (size_t)(n - out_pos));
    double t3 = now_s();
    out_pos   += (size_t)dumped;
    res_len   += (size_t)dumped;

    *agg_mem = HM_MEM(g_hm_buckets, g_hm_max_entries);
    *agg_time = t1 - t0;
    *dump_time = t3 - t2;

    *final_unique = run_reducer(out_buf, out_pos, reduce_time);
    free(out_buf);

    hashmap_aggregator_destroy(agg);
    return res_len;
}

/* ------------------------------------------------------------------ */
/* C — fixed hashmap, dump & swap when full                            */
/* ------------------------------------------------------------------ */
static size_t baseline_C(const kv_pair_t *data, size_t n,
                         size_t *agg_mem, double *agg_time, double *dump_time,
                         int *swaps,
                         double *reduce_time, size_t *final_unique)
{
    size_t res_len = 0;
    *agg_time = 0;
    *dump_time = 0;
    hashmap_aggregator_t *agg =
        hashmap_aggregator_init(g_hm_buckets, g_hm_max_entries, add_fn);

    /* out_buf collects all intermediate + final dumps for the reducer. */
    kv_pair_t *out_buf = (kv_pair_t *)malloc(n * sizeof(kv_pair_t));
    size_t out_pos = 0;

    kv_pair_t *tmp = (kv_pair_t *)malloc(g_hm_max_entries * sizeof(kv_pair_t));
    int swap_count = 0;

    double t0 = now_s();
    for (size_t i = 0; i < n; i++) {
        if (hashmap_aggregator_size(agg) >= g_hm_max_entries) {
            double td = now_s();
            int dumped = hashmap_aggregator_dump(agg, tmp, g_hm_max_entries);
            double td2 = now_s();
            memcpy(out_buf + out_pos, tmp, (size_t)dumped * sizeof(kv_pair_t));
            out_pos += (size_t)dumped;
            res_len += (size_t)dumped;
            *dump_time += td2 - td;
            hashmap_aggregator_destroy(agg);
            agg = hashmap_aggregator_init(g_hm_buckets, g_hm_max_entries,
                                           add_fn);
            swap_count++;
        }
        hashmap_aggregator_reduce(agg, data[i].key, data[i].val);
    }
    double t1 = now_s();

    double t2 = now_s();
    int dumped = hashmap_aggregator_dump(agg, tmp, g_hm_max_entries);
    double t3 = now_s();
    memcpy(out_buf + out_pos, tmp, (size_t)dumped * sizeof(kv_pair_t));
    out_pos += (size_t)dumped;
    res_len += (size_t)dumped;
    *dump_time += t3 - t2;
    free(tmp);

    *agg_mem = HM_MEM(g_hm_buckets, g_hm_max_entries);
    *agg_time = t1 - t0;
    *swaps = swap_count;

    *final_unique = run_reducer(out_buf, out_pos, reduce_time);
    free(out_buf);

    hashmap_aggregator_destroy(agg);
    return res_len;
}

/* ------------------------------------------------------------------ */
/* D — array aggregator, no CMS, FIFO eviction                         */
/* ------------------------------------------------------------------ */
static size_t baseline_D(const kv_pair_t *data, size_t n,
                         size_t *agg_mem, double *agg_time, double *dump_time,
                         double *reduce_time, size_t *final_unique)
{
    size_t res_len = 0;
    array_aggregator_t *agg = array_aggregator_init(
        g_d_table_size, 0, 0, 0, add_fn, 0, 1);

    /* out_buf collects evictions + final dump for the reducer. */
    kv_pair_t *out_buf = (kv_pair_t *)malloc(n * sizeof(kv_pair_t));
    size_t out_pos = 0;

    double t0 = now_s();
    for (size_t i = 0; i < n; i++) {
        kv_pair_t rv =
            array_aggregator_reduce(agg, data[i].key, data[i].val);
        if (rv.key >= 0) {
            out_buf[out_pos++] = rv;
            res_len++;
        }
    }
    double t1 = now_s();

    kv_pair_t *dump_buf = (kv_pair_t *)malloc(g_d_table_size * sizeof(kv_pair_t));
    double t2 = now_s();
    int dumped = array_aggregator_dump_and_delete(agg, dump_buf, g_d_table_size);
    double t3 = now_s();
    memcpy(out_buf + out_pos, dump_buf, (size_t)dumped * sizeof(kv_pair_t));
    out_pos += (size_t)dumped;
    res_len += (size_t)dumped;
    free(dump_buf);

    *agg_mem = ARR_MEM(g_d_table_size);
    *agg_time = t1 - t0;
    *dump_time = t3 - t2;

    *final_unique = run_reducer(out_buf, out_pos, reduce_time);
    free(out_buf);

    array_aggregator_destroy(agg);
    return res_len;
}

/* ------------------------------------------------------------------ */
/* E — array aggregator, CMS + eviction                                */
/* ------------------------------------------------------------------ */
static size_t baseline_E(const kv_pair_t *data, size_t n,
                         size_t *agg_mem, double *agg_time, double *dump_time,
                         double *reduce_time, size_t *final_unique)
{
    size_t res_len = 0;
    array_aggregator_t *agg = array_aggregator_init(
        g_e_table_size, CMS_DEPTH, g_e_cms_width,
        CMS_AGING_INTERVAL, add_fn, 1, CMS_EST_INTERVAL);

    /* out_buf collects evictions + final dump for the reducer. */
    kv_pair_t *out_buf = (kv_pair_t *)malloc(n * sizeof(kv_pair_t));
    size_t out_pos = 0;

    double t0 = now_s();
    for (size_t i = 0; i < n; i++) {
        kv_pair_t rv =
            array_aggregator_reduce_with_eviction(agg, data[i].key, data[i].val);
        if (rv.key >= 0) {
            out_buf[out_pos++] = rv;
            res_len++;
        }
    }
    double t1 = now_s();

    kv_pair_t *dump_buf = (kv_pair_t *)malloc(g_e_table_size * sizeof(kv_pair_t));
    double t2 = now_s();
    int dumped = array_aggregator_dump_and_delete(agg, dump_buf, g_e_table_size);
    double t3 = now_s();
    memcpy(out_buf + out_pos, dump_buf, (size_t)dumped * sizeof(kv_pair_t));
    out_pos += (size_t)dumped;
    res_len += (size_t)dumped;
    free(dump_buf);

    *agg_mem = ARR_MEM(g_e_table_size) + CMS_MEM(CMS_DEPTH, g_e_cms_width);
    *agg_time = t1 - t0;
    *dump_time = t3 - t2;

    *final_unique = run_reducer(out_buf, out_pos, reduce_time);
    free(out_buf);

    array_aggregator_destroy(agg);
    return res_len;
}

/* ========================================================================= */
/* §5  Experiment runner                                                     */
/* ========================================================================= */

static void run_experiment(const kv_pair_t *data, size_t n,
                           size_t ideal_unique, const char *distro_label)
{
    size_t  mem[5];
    double  agg_t[5], dump_t[5], reduce_t[5];
    size_t  out_len[5], final_u[5];
    int     swaps = 0;

    const char *labels[] = {
        "A  (infinite hashmap)       ",
        "B  (hashmap, reject when full)",
        "C  (hashmap, swap when full) ",
        "D  (array, FIFO, no CMS)     ",
        "E  (array, CMS + eviction)   ",
    };

    /* Baseline A — ground truth */
    out_len[0] = baseline_A(data, n, &mem[0], &agg_t[0], &dump_t[0],
                             &reduce_t[0], &final_u[0]);
    size_t ideal_compression = n - ideal_unique;

    /* Remaining baselines */
    out_len[1] = baseline_B(data, n, &mem[1], &agg_t[1], &dump_t[1],
                             &reduce_t[1], &final_u[1]);
    out_len[2] = baseline_C(data, n, &mem[2], &agg_t[2], &dump_t[2], &swaps,
                             &reduce_t[2], &final_u[2]);
    out_len[3] = baseline_D(data, n, &mem[3], &agg_t[3], &dump_t[3],
                             &reduce_t[3], &final_u[3]);
    out_len[4] = baseline_E(data, n, &mem[4], &agg_t[4], &dump_t[4],
                             &reduce_t[4], &final_u[4]);

    double input_bytes = (double)n * sizeof(kv_pair_t);

    LOG_PERF("\n  %-38s  %12s  %10s  %10s  %10s  %10s  %10s\n",
           "Baseline", "Memory (KB)", "Agg GB/s", "Out GB/s", "Agg Rate",
           "Net I/O (s)", "JCT (s)");
    LOG_PERF("  %-38s  %12s  %10s  %10s  %10s  %10s  %10s\n",
           "--------", "-----------", "--------", "--------", "--------",
           "-----------", "-------");

    for (int i = 0; i < 5; i++) {
        double agg_gbps  = input_bytes / agg_t[i] / 1e9;
        double total_t   = agg_t[i] + dump_t[i];
        double out_bytes = (double)out_len[i] * sizeof(kv_pair_t);
        double out_gbps  = (total_t > 0) ? out_bytes / total_t / 1e9 : 0;

        /* Network I/O time: serialize phase-1 output over the link. */
        double net_io_time = out_bytes / (NETWORK_LINK_GBPS * 1e9);

        double jct = agg_t[i] + dump_t[i]
#if ENABLE_NETWORK_PENALTY
                   + net_io_time
#endif
                   + reduce_t[i];

        double agg_rate;
        if (i == 0) {
            agg_rate = 100.0;
        } else if (ideal_compression > 0) {
            size_t actual_comp = (n > out_len[i]) ? (n - out_len[i]) : 0;
            agg_rate = (double)actual_comp / (double)ideal_compression * 100.0;
            if (agg_rate < 0) agg_rate = 0;
            if (agg_rate > 100) agg_rate = 100;
        } else {
            agg_rate = (out_len[i] <= n && out_len[i] == ideal_unique) ? 100.0 : 0.0;
        }

        LOG_PERF("  %-38s  %12.1f  %10.4f  %10.4f  %9.1f%%  %10.6f  %10.4f  [results: %zu, final: %zu]\n",
               labels[i],
               (double)mem[i] / 1024.0,
               agg_gbps,
               out_gbps,
               agg_rate,
               net_io_time,
               jct,
               out_len[i],
               final_u[i]);
    }

    LOG_INFO("\n  Input  : %zu entries  (%.2f MB raw)\n",
           n, input_bytes / 1e6);
    LOG_INFO("  Ideal unique keys (A)  : %zu  ->  compression %.2f%%\n",
           ideal_unique,
           (1.0 - (double)ideal_unique / (double)n) * 100.0);
    if (swaps > 0)
        LOG_INFO("  Baseline C swaps     : %d\n", swaps);
    LOG_INFO("  JCT = agg_time + dump_time + [net_io if penalty on] + reduce_time.\n");
    LOG_INFO("  Network penalty: %s  link: %.0f Gbps\n",
           ENABLE_NETWORK_PENALTY ? "ON" : "OFF", (double)NETWORK_LINK_GBPS);
    (void)distro_label;
}

/* ========================================================================= */
/* §6  Main                                                                  */
/* ========================================================================= */

int main(void)
{
    log_open(LOG_OUTPUT_FILE);
    set_log_level(LOG_LEVEL_PERF);

    /* ---- compute actual aggregator sizes ---- */
    compute_sizes();

    LOG_INFO("================================================================\n");
    LOG_INFO("  Aggregator Performance Benchmark\n");
    LOG_INFO("================================================================\n");
    LOG_INFO("  TOTAL_ENTRIES    = %u\n",   TOTAL_ENTRIES);
    LOG_INFO("  DISTINCT_KEYS    = %d\n",   DISTINCT_KEYS);
    LOG_INFO("  UNIFORM_MODE     = %d\n",   UNIFORM_MODE);
    LOG_INFO("  ZIPF_ALPHA       = %.2f\n", ZIPF_ALPHA);
    LOG_INFO("  ZIPF_ORDER_MODE  = %d\n",   ZIPF_ORDER_MODE);
#if USE_MAX_AGGREGATOR_SIZE
    LOG_INFO("  AUTO SIZE (max %u bytes)\n",  MAX_AGGREGATOR_SIZE);
#else
    LOG_INFO("  MANUAL SIZE (macros)\n");
#endif
    LOG_INFO("  CMS  d=%d  w=%d  interval=%d  aging=%d\n",
           CMS_DEPTH, g_e_cms_width, CMS_EST_INTERVAL, CMS_AGING_INTERVAL);
    LOG_INFO("  BENCH_REPEATS    = %d\n",   BENCH_REPEATS);
    LOG_INFO("  LOG_OUTPUT_FILE  = %s\n",   LOG_OUTPUT_FILE);
    LOG_INFO("  NETWORK_PENALTY  = %s  link=%.0f Gbps\n",
           ENABLE_NETWORK_PENALTY ? "ON" : "OFF", (double)NETWORK_LINK_GBPS);
    LOG_INFO("================================================================\n");
    LOG_INFO("  Actual sizes used:\n");
    LOG_INFO("    A  hm buckets=%d  cap_entries=%d  mem=%zu B\n",
           g_hm_buckets, g_hm_cap_entries,
           HM_MEM(g_hm_buckets, g_hm_cap_entries));
    LOG_INFO("    B/C hm buckets=%d  max_entries=%d  mem=%zu B\n",
           g_hm_buckets, g_hm_max_entries,
           HM_MEM(g_hm_buckets, g_hm_max_entries));
    LOG_INFO("    D  table=%d  mem=%zu B\n",
           g_d_table_size, ARR_MEM(g_d_table_size));
    LOG_INFO("    E  table=%d  cms_w=%d  mem=%zu B\n",
           g_e_table_size, g_e_cms_width,
           ARR_MEM(g_e_table_size) + CMS_MEM(CMS_DEPTH, g_e_cms_width));
    LOG_INFO("================================================================\n");

    /* ---- seed RNG (kv_generator uses rand()) ---- */
    srand(42);

    /* ---- generate uniform data ---- */
    LOG_INFO("\nGenerating uniform data ...\n");
    int *uniform_key_pool = generate_key_pool(DISTINCT_KEYS);
    if (!uniform_key_pool) { LOG_ERRO("Failed to generate uniform key pool\n"); return 1; }
    kv_pair_t *uniform_data = (kv_pair_t *)malloc(TOTAL_ENTRIES * sizeof(kv_pair_t));
    if (!uniform_data) { perror("malloc"); return 1; }
    int uniform_distinct = generate_uniform_kv_pairs(uniform_data, TOTAL_ENTRIES,
        DISTINCT_KEYS, uniform_key_pool, UNIFORM_MODE);
    LOG_INFO("  Actual distinct keys in uniform data: %d\n", uniform_distinct);

    /* ---- generate Zipf data ---- */
    LOG_INFO("Generating Zipf data (alpha=%.2f, order_mode=%d) ...\n", ZIPF_ALPHA, ZIPF_ORDER_MODE);
    int *zipf_key_pool = generate_key_pool(DISTINCT_KEYS);
    if (!zipf_key_pool) { LOG_ERRO("Failed to generate Zipf key pool\n"); return 1; }
    kv_pair_t *zipf_data = (kv_pair_t *)malloc(TOTAL_ENTRIES * sizeof(kv_pair_t));
    if (!zipf_data) { perror("malloc"); return 1; }
    int zipf_distinct = generate_zipf_kv_pairs(zipf_data, TOTAL_ENTRIES,
        DISTINCT_KEYS, ZIPF_ALPHA, ZIPF_ORDER_MODE, zipf_key_pool);
    LOG_INFO("  Actual distinct ranks in Zipf data: %d\n", zipf_distinct);

    /* ---- count unique keys (for aggregation rate ground truth) ---- */
    LOG_INFO("\nCounting unique keys (uniform) ...\n");
    size_t uniform_unique = count_unique(uniform_data, TOTAL_ENTRIES);
    LOG_INFO("  Unique: %zu  (%.1f%% of pool)\n",
           uniform_unique,
           (double)uniform_unique / DISTINCT_KEYS * 100.0);

    LOG_INFO("Counting unique keys (Zipf) ...\n");
    size_t zipf_unique = count_unique(zipf_data, TOTAL_ENTRIES);
    LOG_INFO("  Unique: %zu  (%.1f%% of pool)\n",
           zipf_unique,
           (double)zipf_unique / DISTINCT_KEYS * 100.0);

    /* ---- run experiments ---- */
    for (int rep = 0; rep < BENCH_REPEATS; rep++) {
        LOG_INFO("\n================================================================\n");
        LOG_INFO("  Run %d/%d  Distribution: Uniform\n", rep + 1, BENCH_REPEATS);
        LOG_INFO("================================================================\n");
        run_experiment(uniform_data, TOTAL_ENTRIES, uniform_unique, "Uniform");

        LOG_INFO("\n================================================================\n");
        LOG_INFO("  Run %d/%d  Distribution: Zipf (alpha=%.2f)\n",
               rep + 1, BENCH_REPEATS, ZIPF_ALPHA);
        LOG_INFO("================================================================\n");
        run_experiment(zipf_data, TOTAL_ENTRIES, zipf_unique, "Zipf");
    }

    /* ---- cleanup ---- */
    free(uniform_data);
    free(zipf_data);
    free(uniform_key_pool);
    free(zipf_key_pool);

    LOG_INFO("\n================================================================\n");
    LOG_INFO("  Done. Results written to %s\n", LOG_OUTPUT_FILE);
    LOG_INFO("================================================================\n");

    log_close();
    return 0;
}
