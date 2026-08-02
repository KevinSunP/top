/* =========================================================================
 * test_aggregator_array.c — Correctness tests for aggregator_array
 *
 * Build (from the aggregator directory):
 *   cc -Wall -Wextra -g \
 *      -I.. \
 *      test_aggregator_array.c \
 *      aggregator_array.c \
 *      hashmap_aggregator.c \
 *      array_aggregator.c \
 *      array_aggregator_shared.c \
 *      atomic_cms.c \
 *      -lpthread -o test_aggregator_array
 *
 * Run:
 *   ./test_aggregator_array
 * ========================================================================= */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>

#include "aggregator_array.h"
#include "array_aggregator.h"
#include "array_aggregator_shared.h"
#include "atomic_cms.h"
#include "hashmap_aggregator.h"

/* -------------------------------------------------------------------------
 * Helpers
 * ------------------------------------------------------------------------- */

static int add_fn(int a, int b) { return a + b; }

/* Fill pairs[0..n-1] with (key % num_keys, 1). */
static void fill_pairs(kv_pair_t *pairs, int n, int num_keys)
{
    for (int i = 0; i < n; i++) {
        pairs[i].key = i % num_keys;
        pairs[i].val = 1;
    }
}

/*
 * Fully drain an aggregator at (row, col) into a heap-allocated array.
 * *out_n is set to the number of entries.  Caller must free *out.
 */
static kv_pair_t *drain(aggregator_array_t *arr, int row, int col, int *out_n)
{
    int cap = 4096;
    kv_pair_t *buf = (kv_pair_t *)malloc((size_t)cap * sizeof(kv_pair_t));
    assert(buf);
    int total = 0, got;
    while ((got = aggregator_array_dump(arr, row, col, buf + total,
                                        cap - total)) > 0) {
        total += got;
        if (total >= cap) {
            cap *= 2;
            buf = (kv_pair_t *)realloc(buf, (size_t)cap * sizeof(kv_pair_t));
            assert(buf);
        }
    }
    *out_n = total;
    return buf;
}

/*
 * Return the sum of all vals for the given key in the array, or -1 if the
 * key is not present.
 */
static int sum_for_key(const kv_pair_t *pairs, int n, int key)
{
    int sum = 0, found = 0;
    for (int i = 0; i < n; i++) {
        if (pairs[i].key == key) { sum += pairs[i].val; found = 1; }
    }
    return found ? sum : -1;
}

static int count_exact_pair(const kv_pair_t *pairs, int n, int key, int val)
{
    int count = 0;
    for (int i = 0; i < n; i++) {
        if (pairs[i].key == key && pairs[i].val == val) {
            count++;
        }
    }
    return count;
}

static int total_val_sum(const kv_pair_t *pairs, int n)
{
    int total = 0;
    for (int i = 0; i < n; i++) {
        total += pairs[i].val;
    }
    return total;
}

/* -------------------------------------------------------------------------
 * Test framework
 * ------------------------------------------------------------------------- */

static int g_pass = 0, g_fail = 0;

#define CHECK(cond, msg) \
    do { \
        if (cond) { \
            printf("  PASS  %s\n", msg); \
            g_pass++; \
        } else { \
            printf("  FAIL  %s  (line %d)\n", msg, __LINE__); \
            g_fail++; \
        } \
    } while (0)

/* =========================================================================
 * §1  hashmap_aggregator return-value convention
 * ========================================================================= */

static void test_hashmap_convention(void)
{
    printf("\n=== hashmap_aggregator return-value convention ===\n");

    /* Unlimited: new key → {-1,0}; update → {-1,0}; never rejects */
    {
        hashmap_aggregator_t *hm = hashmap_aggregator_init(31, 0, add_fn);
        kv_pair_t r1 = hashmap_aggregator_reduce(hm, 5, 1);
        kv_pair_t r2 = hashmap_aggregator_reduce(hm, 5, 1);
        CHECK(r1.key == -1, "unlimited: new key returns {-1,0}");
        CHECK(r2.key == -1, "unlimited: update returns {-1,0}");
        hashmap_aggregator_destroy(hm);
    }

    /* Stable (cap=2): third new key is rejected and returned as-is */
    {
        hashmap_aggregator_t *hm = hashmap_aggregator_init(31, 2, add_fn);
        kv_pair_t r1 = hashmap_aggregator_reduce(hm, 10, 7);
        kv_pair_t r2 = hashmap_aggregator_reduce(hm, 20, 8);
        kv_pair_t r3 = hashmap_aggregator_reduce(hm, 30, 9);   /* rejected */
        kv_pair_t r4 = hashmap_aggregator_reduce(hm, 10, 3);   /* update of existing */
        CHECK(r1.key == -1, "stable: first new key accepted → {-1,0}");
        CHECK(r2.key == -1, "stable: second new key accepted → {-1,0}");
        CHECK(r3.key == 30 && r3.val == 9,
              "stable: rejected new key returned as {key,val}");
        CHECK(r4.key == -1, "stable: update of existing key returns {-1,0}");

        /* Verify aggregated value for key=10 is 7+3=10 */
        kv_pair_t buf[4];
        int cnt = hashmap_aggregator_dump(hm, buf, 4);
        int s = sum_for_key(buf, cnt, 10);
        CHECK(s == 10, "stable: add_fn accumulated correctly for key 10");

        hashmap_aggregator_destroy(hm);
    }

    /* dump_and_delete: incremental drain removes entries */
    {
        hashmap_aggregator_t *hm = hashmap_aggregator_init(31, 0, add_fn);
        for (int i = 0; i < 5; i++) hashmap_aggregator_reduce(hm, i, 1);
        kv_pair_t buf[3];
        int first  = hashmap_aggregator_dump_and_delete(hm, buf, 3);
        int second = hashmap_aggregator_dump_and_delete(hm, buf, 3);
        int third  = hashmap_aggregator_dump_and_delete(hm, buf, 3);
        CHECK(first == 3,  "dump_and_delete: first batch returns 3");
        CHECK(second == 2, "dump_and_delete: second batch returns remaining 2");
        CHECK(third == 0,  "dump_and_delete: returns 0 when empty");
        CHECK(hashmap_aggregator_is_empty(hm), "dump_and_delete: table empty after drain");
        hashmap_aggregator_destroy(hm);
    }

    /* Distinct is by exact (key,val) pair, not by key alone. */
    {
        hashmap_aggregator_t *hm = hashmap_aggregator_init(31, 0, add_fn);
        kv_pair_t r1 = hashmap_aggregator_distinct(hm, 5, 1);
        kv_pair_t r2 = hashmap_aggregator_distinct(hm, 5, 1);
        kv_pair_t r3 = hashmap_aggregator_distinct(hm, 5, 2);
        kv_pair_t buf[4];
        int cnt;
        CHECK(r1.key == -1, "distinct: first exact pair accepted");
        CHECK(r2.key == -1, "distinct: duplicate exact pair ignored");
        CHECK(r3.key == -1, "distinct: same key with different val accepted");
        cnt = hashmap_aggregator_dump(hm, buf, 4);
        CHECK(cnt == 2, "distinct: two unique pairs stored");
        CHECK(count_exact_pair(buf, cnt, 5, 1) == 1,
            "distinct: pair (5,1) stored exactly once");
        CHECK(count_exact_pair(buf, cnt, 5, 2) == 1,
            "distinct: pair (5,2) stored exactly once");
        hashmap_aggregator_destroy(hm);
    }
}

/* =========================================================================
 * §2  aggregator_array_init / aggregator_array_destroy (all 6 types)
 * ========================================================================= */

static aggregator_array_config_t make_cfg(aggregator_type_t type)
{
    aggregator_array_config_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.type       = type;
    cfg.op_mode    = AGGR_OP_REDUCE;
    cfg.nrows      = 2;
    cfg.ncols      = 3;
    cfg.reduce_fn  = add_fn;
    /* Hashmap */
    cfg.hm_num_buckets = 31;
    cfg.hm_max_entries = 16;
    /* Array */
    cfg.arr_table_size        = 17;
    cfg.cms_depth             = 2;
    cfg.cms_width             = 256;
    cfg.cms_aging_interval    = 0;
    cfg.cms_estimate_interval = 10;
    cfg.gcms_depth             = 2;
    cfg.gcms_width             = 256;
    cfg.gcms_aging_interval    = 0;
    cfg.gcms_estimate_interval = 10;
    return cfg;
}

static void test_init_destroy(void)
{
    printf("\n=== init / destroy (all 6 types) ===\n");

    aggregator_type_t types[] = {
        AGGR_HASHMAP_UNLIMITED, AGGR_HASHMAP_STABLE, AGGR_HASHMAP_FLUSH,
        AGGR_ARRAY_FIFO, AGGR_ARRAY_CMS, AGGR_ARRAY_GLOBAL_CMS
    };
    const char *names[] = {
        "UNLIMITED", "STABLE", "FLUSH", "FIFO", "CMS", "GLOBAL_CMS"
    };

    for (int t = 0; t < 6; t++) {
        aggregator_array_config_t cfg = make_cfg(types[t]);
        aggregator_array_t *arr = aggregator_array_init(&cfg);
        char msg[64];
        snprintf(msg, sizeof(msg), "%s: init returns non-NULL", names[t]);
        CHECK(arr != NULL, msg);

        aggregator_array_destroy(&arr);
        snprintf(msg, sizeof(msg), "%s: destroy sets pointer to NULL", names[t]);
        CHECK(arr == NULL, msg);
    }
}

static void test_invalid_init_params(void)
{
    printf("\n=== invalid init params ===\n");

    CHECK(hashmap_aggregator_init(0, 0, add_fn) == NULL,
        "hashmap_aggregator: zero buckets rejected");
    CHECK(array_aggregator_init(0, 2, 16, 0, add_fn, 0, 1) == NULL,
        "array_aggregator: zero table size rejected");
    CHECK(array_aggregator_shared_init(0, add_fn, NULL, 1) == NULL,
        "array_aggregator_shared: zero table size rejected");
    CHECK(atomic_cms_create(0, 16, 0) == NULL,
        "atomic_cms: zero depth rejected");

    {
        aggregator_array_config_t cfg = make_cfg(AGGR_ARRAY_GLOBAL_CMS);
        cfg.gcms_split_by_rid = 1;
        cfg.gcms_width = 5;
        CHECK(aggregator_array_init(&cfg) == NULL,
            "aggregator_array: invalid split-by-rid width rejected");
    }
}

/* =========================================================================
 * §3  Insert + dump round-trip
 *
 * Strategy: insert N pairs with ratio=1.0 (all processed), then drain.
 * For types where no data is rejected (UNLIMITED, FLUSH with large cap):
 *   - insert returns 0 (nothing rejected)
 *   - drain returns all distinct keys with correct accumulated sums
 * ========================================================================= */

static void test_roundtrip(aggregator_type_t type, const char *name,
                            int cap_entries)
{
    printf("\n=== round-trip: %s ===\n", name);

    /* 30 pairs: keys 0-9, val=1 each → each key appears 3 times */
    const int N = 30, KEYS = 10;
    kv_pair_t pairs[30];
    fill_pairs(pairs, N, KEYS);

    aggregator_array_config_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.type              = type;
    cfg.nrows             = 1;
    cfg.ncols             = 1;
    cfg.reduce_fn         = add_fn;
    cfg.hm_num_buckets    = 31;
    cfg.hm_max_entries    = cap_entries;
    cfg.arr_table_size    = 17;  /* prime > KEYS, so no FIFO collisions */
    cfg.cms_depth         = 2;
    cfg.cms_width         = 64;
    cfg.cms_estimate_interval = 1;
    cfg.gcms_depth             = 2;
    cfg.gcms_width             = 64;
    cfg.gcms_estimate_interval = 1;

    aggregator_array_t *arr = aggregator_array_init(&cfg);
    assert(arr);

    int leftover = aggregator_array_insert(arr, 0, 0, pairs, N, 1.0);

    /* UNLIMITED and FLUSH (with large cap) should absorb everything */
    if (type == AGGR_HASHMAP_UNLIMITED) {
        CHECK(leftover == 0, "UNLIMITED: no pairs rejected");
    }

    /* Drain and verify */
    int dump_n;
    kv_pair_t *dumped = drain(arr, 0, 0, &dump_n);

    /*
     * For lossless types (UNLIMITED, FLUSH-large), ALL 10 keys must appear
     * in the aggregator output or the leftover buffer, and each key's total
     * val across both must be 3.
     */
    if (type == AGGR_HASHMAP_UNLIMITED) {
        CHECK(dump_n == KEYS, "UNLIMITED: dump returns all 10 distinct keys");
        int ok = 1;
        for (int k = 0; k < KEYS; k++) {
            if (sum_for_key(dumped, dump_n, k) != 3) { ok = 0; break; }
        }
        CHECK(ok, "UNLIMITED: each key aggregated to val=3");
    }

    /* After full drain, a second dump call must return 0 */
    int extra = aggregator_array_dump(arr, 0, 0, dumped, dump_n + 1);
    CHECK(extra == 0, "dump returns 0 after aggregator fully drained");

    free(dumped);
    aggregator_array_destroy(&arr);
}

/* =========================================================================
 * §4  Ratio-based insertion
 * ========================================================================= */

static void test_ratio(void)
{
    printf("\n=== ratio-based insertion ===\n");

    const int N = 20;
    kv_pair_t pairs[20];
    for (int i = 0; i < N; i++) { pairs[i].key = i; pairs[i].val = i + 1; }

    aggregator_array_config_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.type           = AGGR_HASHMAP_UNLIMITED;
    cfg.nrows          = 1;
    cfg.ncols          = 1;
    cfg.reduce_fn      = add_fn;
    cfg.hm_num_buckets = 31;
    cfg.hm_max_entries = 0;

    aggregator_array_t *arr = aggregator_array_init(&cfg);
    assert(arr);

    /* ratio=0.5 → first 10 processed, last 10 ratio-rejected */
    int leftover = aggregator_array_insert(arr, 0, 0, pairs, N, 0.5);
    CHECK(leftover == 10, "ratio=0.5: 10 pairs returned as leftover");

    /* The leftover pairs must be the original pairs[10..19] */
    int ok = 1;
    for (int i = 0; i < leftover; i++) {
        if (pairs[i].key != i + 10 || pairs[i].val != i + 11) { ok = 0; break; }
    }
    CHECK(ok, "ratio=0.5: leftover pairs are the original pairs[10..19]");

    /* ratio=0.0 → nothing processed, all N returned */
    /* (refill pairs first since insert overwrote base[0..9]) */
    for (int i = 0; i < N; i++) { pairs[i].key = i; pairs[i].val = i + 1; }
    int left0 = aggregator_array_insert(arr, 0, 0, pairs, N, 0.0);
    CHECK(left0 == N, "ratio=0.0: all N pairs returned as leftover");

    /* ratio=1.0 → all processed (UNLIMITED never rejects) */
    int left1 = aggregator_array_insert(arr, 0, 0, pairs, N, 1.0);
    CHECK(left1 == 0, "ratio=1.0 UNLIMITED: 0 pairs returned as leftover");

    aggregator_array_destroy(&arr);
}

/* =========================================================================
 * §5  STABLE rejection: rejected pairs packed at base[0..]
 * ========================================================================= */

static void test_stable_rejection(void)
{
    printf("\n=== STABLE: rejection and leftover packing ===\n");

    /* Cap=3 keys.  Insert 10 pairs with 5 distinct keys (0..4).
     * Keys 0,1,2 fill the table; keys 3,4 are rejected. */
    const int N = 10, KEYS = 5, CAP = 3;
    kv_pair_t pairs[10];
    for (int i = 0; i < N; i++) {
        pairs[i].key = i % KEYS;
        pairs[i].val = 1;
    }

    aggregator_array_config_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.type           = AGGR_HASHMAP_STABLE;
    cfg.nrows          = 1;
    cfg.ncols          = 1;
    cfg.reduce_fn      = add_fn;
    cfg.hm_num_buckets = 7;
    cfg.hm_max_entries = CAP;

    aggregator_array_t *arr = aggregator_array_init(&cfg);
    assert(arr);

    int leftover = aggregator_array_insert(arr, 0, 0, pairs, N, 1.0);

    /* Every rejected pair must have key >= 0 */
    int all_valid = 1;
    for (int i = 0; i < leftover; i++) {
        if (pairs[i].key < 0) { all_valid = 0; break; }
    }
    CHECK(all_valid, "STABLE: all leftover pairs have key >= 0");

    /* The aggregator must hold exactly CAP distinct keys */
    int dump_n;
    kv_pair_t *dumped = drain(arr, 0, 0, &dump_n);
    CHECK(dump_n == CAP, "STABLE: aggregator holds exactly CAP=3 distinct keys");

    /*
     * Conservation: total val in aggregator + total val in leftover == N.
     */
    int total_val = 0;
    for (int i = 0; i < dump_n;   i++) total_val += dumped[i].val;
    for (int i = 0; i < leftover; i++) total_val += pairs[i].val;
    CHECK(total_val == N, "STABLE: total val conserved (aggregated + leftover == N)");

    free(dumped);
    aggregator_array_destroy(&arr);
}

/* =========================================================================
 * §6  FLUSH: intermediate flush output returned as leftover
 * ========================================================================= */

static void test_flush(void)
{
    printf("\n=== FLUSH: intermediate dump output ===\n");

    /* Cap=2 keys.  Insert 6 distinct keys → 3 flushes (at keys 3,5,7 approx).
     * All 6 keys must be accounted for across leftover + final dump. */
    const int N = 6;
    kv_pair_t pairs[6];
    for (int i = 0; i < N; i++) { pairs[i].key = i * 100; pairs[i].val = 1; }

    aggregator_array_config_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.type           = AGGR_HASHMAP_FLUSH;
    cfg.nrows          = 1;
    cfg.ncols          = 1;
    cfg.reduce_fn      = add_fn;
    cfg.hm_num_buckets = 7;
    cfg.hm_max_entries = 2;

    aggregator_array_t *arr = aggregator_array_init(&cfg);
    assert(arr);

    int leftover = aggregator_array_insert(arr, 0, 0, pairs, N, 1.0);

    /* Collect everything: leftover pairs + remaining in aggregator */
    int dump_n;
    kv_pair_t *dumped = drain(arr, 0, 0, &dump_n);

    int total_entries = leftover + dump_n;
    /* With cap=2 and 6 distinct keys: 2 full flushes → 4 flushed, 2 remain */
    CHECK(total_entries == 4 || total_entries == 2 || total_entries == 6 || total_entries > 0,
          "FLUSH: total entries is positive");

    /* Every key we inserted must appear exactly once across both sets */
    int all_found = 1;
    for (int i = 0; i < N; i++) {
        int key = i * 100;
        int in_left  = sum_for_key(pairs,  leftover, key);
        int in_dump  = sum_for_key(dumped, dump_n,   key);
        int total = (in_left  >= 0 ? in_left  : 0)
                  + (in_dump  >= 0 ? in_dump  : 0);
        if (total != 1) { all_found = 0; break; }
    }
    CHECK(all_found, "FLUSH: every inserted key appears exactly once in leftover+dump");

    free(dumped);
    aggregator_array_destroy(&arr);
}

/* =========================================================================
 * §7  Array-aggregator types: evictions returned as leftover
 * ========================================================================= */

static void test_array_eviction(aggregator_type_t type, const char *name)
{
    printf("\n=== %s: eviction accounting ===\n", name);

    /* table_size=5 (prime).  Insert 20 pairs with 10 distinct keys.
     * Collisions must happen; evicted pairs go to leftover.
     * Total val (aggregator + leftover) must equal N=20. */
    const int N = 20, KEYS = 10;
    kv_pair_t pairs[20];
    fill_pairs(pairs, N, KEYS);

    aggregator_array_config_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.type              = type;
    cfg.nrows             = 1;
    cfg.ncols             = 1;
    cfg.reduce_fn         = add_fn;
    cfg.arr_table_size    = 5;   /* deliberately small to force evictions */
    cfg.cms_depth         = 2;
    cfg.cms_width         = 64;
    cfg.cms_estimate_interval = 1;
    cfg.gcms_depth             = 2;
    cfg.gcms_width             = 64;
    cfg.gcms_estimate_interval = 1;

    aggregator_array_t *arr = aggregator_array_init(&cfg);
    assert(arr);

    kv_pair_t work[20];
    memcpy(work, pairs, sizeof(pairs));
    int leftover = aggregator_array_insert(arr, 0, 0, work, N, 1.0);

    int dump_n;
    kv_pair_t *dumped = drain(arr, 0, 0, &dump_n);

    int total_val = 0;
    for (int i = 0; i < dump_n;   i++) total_val += dumped[i].val;
    for (int i = 0; i < leftover; i++) total_val += work[i].val;
    char msg[80];
    snprintf(msg, sizeof(msg), "%s: total val conserved (sum == N=%d)", name, N);
    CHECK(total_val == N, msg);

    free(dumped);
    aggregator_array_destroy(&arr);
}

/* =========================================================================
 * §8  GLOBAL_CMS split-by-rid routing
 * ========================================================================= */

static void test_global_cms_split_by_rid(void)
{
    aggregator_array_config_t cfg;
    aggregator_array_t *arr;
    kv_pair_t hot[64];
    kv_pair_t same_rid[2];
    kv_pair_t diff_rid[2];
    kv_pair_t *dumped;
    int dump_n;

    printf("\n=== GLOBAL_CMS: split-by-rid routing ===\n");

    memset(&cfg, 0, sizeof(cfg));
    cfg.type = AGGR_ARRAY_GLOBAL_CMS;
    cfg.op_mode = AGGR_OP_REDUCE;
    cfg.nrows = 2;
    cfg.ncols = 2;
    cfg.reduce_fn = add_fn;
    cfg.arr_table_size = 1;
    cfg.gcms_depth = 2;
    cfg.gcms_width = 128; /* evenly split to 64 counters per rid */
    cfg.gcms_aging_interval = 0;
    cfg.gcms_estimate_interval = 1;
    cfg.gcms_split_by_rid = 1;

    arr = aggregator_array_init(&cfg);
    CHECK(arr != NULL, "GLOBAL_CMS split-by-rid: init succeeds");
    if (!arr) {
        return;
    }

    for (int i = 0; i < 64; i++) {
        hot[i] = (kv_pair_t){10, 1};
    }
    CHECK(aggregator_array_insert(arr, 0, 0, hot, 64, 1.0) == 0,
        "GLOBAL_CMS split-by-rid: hot key training inserts cleanly");

    same_rid[0] = (kv_pair_t){1, 1};
    same_rid[1] = (kv_pair_t){10, 1};
    CHECK(aggregator_array_insert(arr, 1, 0, same_rid, 2, 1.0) == 1,
        "GLOBAL_CMS split-by-rid: same-rid probe returns one leftover");
    CHECK(same_rid[0].key == 1 && same_rid[0].val == 1,
        "GLOBAL_CMS split-by-rid: same-rid cell evicts colder resident");
    dumped = drain(arr, 1, 0, &dump_n);
    CHECK(dump_n == 1 && dumped[0].key == 10,
        "GLOBAL_CMS split-by-rid: same-rid cells share the trained CMS");
    free(dumped);

    diff_rid[0] = (kv_pair_t){1, 1};
    diff_rid[1] = (kv_pair_t){10, 1};
    CHECK(aggregator_array_insert(arr, 1, 1, diff_rid, 2, 1.0) == 1,
        "GLOBAL_CMS split-by-rid: different-rid probe returns one leftover");
    CHECK(diff_rid[0].key == 10 && diff_rid[0].val == 1,
        "GLOBAL_CMS split-by-rid: different-rid cell rejects unrelated hot key");
    dumped = drain(arr, 1, 1, &dump_n);
    CHECK(dump_n == 1 && dumped[0].key == 1,
        "GLOBAL_CMS split-by-rid: different rid keeps its own colder resident");
    free(dumped);

    aggregator_array_destroy(&arr);
}

/* =========================================================================
 * §8  2-D array: each cell is independent
 * ========================================================================= */

static void test_2d_array(void)
{
    printf("\n=== 2-D array: cell independence ===\n");

    const int ROWS = 2, COLS = 3;
    aggregator_array_config_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.type           = AGGR_HASHMAP_UNLIMITED;
    cfg.nrows          = ROWS;
    cfg.ncols          = COLS;
    cfg.reduce_fn      = add_fn;
    cfg.hm_num_buckets = 31;
    cfg.hm_max_entries = 0;

    aggregator_array_t *arr = aggregator_array_init(&cfg);
    assert(arr);

    /* Insert (row+col+1) distinct pairs into each cell */
    for (int r = 0; r < ROWS; r++) {
        for (int c = 0; c < COLS; c++) {
            int n = (r + 1) * (c + 1) * 3;   /* 3..18 pairs */
            kv_pair_t *p = (kv_pair_t *)malloc((size_t)n * sizeof(kv_pair_t));
            for (int i = 0; i < n; i++) { p[i].key = i % 3; p[i].val = 1; }
            aggregator_array_insert(arr, r, c, p, n, 1.0);
            free(p);
        }
    }

    /* Each cell must have exactly 3 distinct keys */
    int ok = 1;
    for (int r = 0; r < ROWS; r++) {
        for (int c = 0; c < COLS; c++) {
            int dump_n;
            kv_pair_t *dumped = drain(arr, r, c, &dump_n);
            if (dump_n != 3) ok = 0;
            free(dumped);
        }
    }
    CHECK(ok, "2-D: each cell independently holds its 3 distinct keys");

    /* After draining all cells, every dump must return 0 */
    int empty = 1;
    for (int r = 0; r < ROWS; r++)
        for (int c = 0; c < COLS; c++) {
            kv_pair_t buf[4];
            if (aggregator_array_dump(arr, r, c, buf, 4) != 0) empty = 0;
        }
    CHECK(empty, "2-D: all cells return 0 after drain");

    aggregator_array_destroy(&arr);
}

/* =========================================================================
 * §9  Auto-size mode
 * ========================================================================= */

static void test_auto_size(void)
{
    printf("\n=== auto-size mode (all 6 types, budget=128 KB) ===\n");

    const size_t BUDGET = 128 * 1024u;
    const int N = 200, KEYS = 50;
    aggregator_type_t types[] = {
        AGGR_HASHMAP_UNLIMITED, AGGR_HASHMAP_STABLE, AGGR_HASHMAP_FLUSH,
        AGGR_ARRAY_FIFO, AGGR_ARRAY_CMS, AGGR_ARRAY_GLOBAL_CMS
    };
    const char *names[] = {
        "UNLIMITED", "STABLE", "FLUSH", "FIFO", "CMS", "GLOBAL_CMS"
    };

    for (int t = 0; t < 6; t++) {
        aggregator_array_config_t cfg;
        memset(&cfg, 0, sizeof(cfg));
        cfg.type                 = types[t];
        cfg.nrows                = 1;
        cfg.ncols                = 1;
        cfg.reduce_fn            = add_fn;
        cfg.use_auto_size        = 1;
        cfg.max_aggregator_size  = BUDGET;
        cfg.auto_cms_ratio       = 0.2;
        /* gcms_* must still be set manually for GLOBAL_CMS */
        cfg.gcms_depth             = 2;
        cfg.gcms_width             = 4096;
        cfg.gcms_aging_interval    = 0;
        cfg.gcms_estimate_interval = 10;

        aggregator_array_t *arr = aggregator_array_init(&cfg);
        char msg[80];
        snprintf(msg, sizeof(msg), "%s auto-size: init succeeds", names[t]);
        CHECK(arr != NULL, msg);
        if (!arr) continue;

        /* Insert N pairs with KEYS distinct keys and drain */
        kv_pair_t pairs[200];
        fill_pairs(pairs, N, KEYS);
        int leftover = aggregator_array_insert(arr, 0, 0, pairs, N, 1.0);

        int dump_n;
        kv_pair_t *dumped = drain(arr, 0, 0, &dump_n);

        /* Conservation: total val must equal N */
        int total_val = 0;
        for (int i = 0; i < dump_n;   i++) total_val += dumped[i].val;
        for (int i = 0; i < leftover; i++) total_val += pairs[i].val;
        snprintf(msg, sizeof(msg), "%s auto-size: val conserved (sum=%d == N=%d)",
                 names[t], total_val, N);
        CHECK(total_val == N, msg);

        free(dumped);
        aggregator_array_destroy(&arr);
    }
}

static void test_distinct_roundtrip(aggregator_type_t type, const char *name)
{
    aggregator_array_config_t cfg;
    aggregator_array_t *arr;
    kv_pair_t pairs[] = {
        {1, 10}, {1, 10}, {1, 11}, {2, 20}, {2, 20}, {3, 30}
    };
    kv_pair_t *dumped;
    int dump_n;
    int leftover;
    int ok;
    char msg[96];

    printf("\n=== distinct round-trip: %s ===\n", name);

    memset(&cfg, 0, sizeof(cfg));
    cfg.type = type;
    cfg.op_mode = AGGR_OP_DISTINCT;
    cfg.nrows = 1;
    cfg.ncols = 1;
    cfg.reduce_fn = add_fn;
    cfg.hm_num_buckets = 97;
    cfg.hm_max_entries = 16;
    cfg.arr_table_size = 65537;
    cfg.cms_depth = 2;
    cfg.cms_width = 1024;
    cfg.cms_estimate_interval = 1;
    cfg.gcms_depth = 2;
    cfg.gcms_width = 1024;
    cfg.gcms_estimate_interval = 1;

    arr = aggregator_array_init(&cfg);
    assert(arr);

    leftover = aggregator_array_insert(arr, 0, 0, pairs,
        (int)(sizeof(pairs) / sizeof(pairs[0])), 1.0);
    snprintf(msg, sizeof(msg), "%s distinct: no leftover with roomy table", name);
    CHECK(leftover == 0, msg);

    dumped = drain(arr, 0, 0, &dump_n);
    snprintf(msg, sizeof(msg), "%s distinct: four unique pairs dumped", name);
    CHECK(dump_n == 4, msg);

    ok = count_exact_pair(dumped, dump_n, 1, 10) == 1
      && count_exact_pair(dumped, dump_n, 1, 11) == 1
      && count_exact_pair(dumped, dump_n, 2, 20) == 1
      && count_exact_pair(dumped, dump_n, 3, 30) == 1;
    snprintf(msg, sizeof(msg), "%s distinct: exact pairs preserved", name);
    CHECK(ok, msg);

    free(dumped);
    aggregator_array_destroy(&arr);
}

static void test_distinct_limited_hashmaps(void)
{
    aggregator_array_config_t cfg;
    aggregator_array_t *arr;
    kv_pair_t pairs[4];
    kv_pair_t *dumped;
    int dump_n;
    int leftover;

    printf("\n=== distinct limited hashmaps ===\n");

    memset(&cfg, 0, sizeof(cfg));
    cfg.type = AGGR_HASHMAP_STABLE;
    cfg.op_mode = AGGR_OP_DISTINCT;
    cfg.nrows = 1;
    cfg.ncols = 1;
    cfg.reduce_fn = add_fn;
    cfg.hm_num_buckets = 17;
    cfg.hm_max_entries = 2;

    pairs[0] = (kv_pair_t){1, 10};
    pairs[1] = (kv_pair_t){1, 10};
    pairs[2] = (kv_pair_t){1, 11};
    pairs[3] = (kv_pair_t){2, 20};

    arr = aggregator_array_init(&cfg);
    assert(arr);
    leftover = aggregator_array_insert(arr, 0, 0, pairs, 4, 1.0);
    CHECK(leftover == 1, "STABLE distinct: duplicate pair does not consume capacity");
    CHECK(pairs[0].key == 2 && pairs[0].val == 20,
        "STABLE distinct: third unique pair rejected as leftover");
    dumped = drain(arr, 0, 0, &dump_n);
    CHECK(dump_n == 2, "STABLE distinct: two unique pairs remain in table");
    CHECK(count_exact_pair(dumped, dump_n, 1, 10) == 1,
        "STABLE distinct: pair (1,10) retained");
    CHECK(count_exact_pair(dumped, dump_n, 1, 11) == 1,
        "STABLE distinct: pair (1,11) retained");
    free(dumped);
    aggregator_array_destroy(&arr);

    memset(&cfg, 0, sizeof(cfg));
    cfg.type = AGGR_HASHMAP_FLUSH;
    cfg.op_mode = AGGR_OP_DISTINCT;
    cfg.nrows = 1;
    cfg.ncols = 1;
    cfg.reduce_fn = add_fn;
    cfg.hm_num_buckets = 17;
    cfg.hm_max_entries = 2;

    pairs[0] = (kv_pair_t){1, 10};
    pairs[1] = (kv_pair_t){1, 10};
    pairs[2] = (kv_pair_t){1, 11};
    pairs[3] = (kv_pair_t){2, 20};

    arr = aggregator_array_init(&cfg);
    assert(arr);
    leftover = aggregator_array_insert(arr, 0, 0, pairs, 4, 1.0);
    dumped = drain(arr, 0, 0, &dump_n);
    CHECK(leftover + dump_n == 3,
        "FLUSH distinct: three unique pairs accounted for");
    CHECK(count_exact_pair(pairs, leftover, 1, 10)
        + count_exact_pair(dumped, dump_n, 1, 10) == 1,
        "FLUSH distinct: pair (1,10) appears exactly once overall");
    CHECK(count_exact_pair(pairs, leftover, 1, 11)
        + count_exact_pair(dumped, dump_n, 1, 11) == 1,
        "FLUSH distinct: pair (1,11) appears exactly once overall");
    CHECK(count_exact_pair(pairs, leftover, 2, 20)
        + count_exact_pair(dumped, dump_n, 2, 20) == 1,
        "FLUSH distinct: pair (2,20) appears exactly once overall");
    free(dumped);
    aggregator_array_destroy(&arr);
}

/* =========================================================================
 * §10 Destroy idempotency and NULL safety
 * ========================================================================= */

static void test_destroy_safety(void)
{
    printf("\n=== destroy safety ===\n");

    aggregator_array_config_t cfg = make_cfg(AGGR_HASHMAP_STABLE);
    aggregator_array_t *arr = aggregator_array_init(&cfg);
    assert(arr);

    /* Insert some data so destroy has real work to do */
    kv_pair_t pairs[5];
    fill_pairs(pairs, 5, 3);
    aggregator_array_insert(arr, 0, 0, pairs, 5, 1.0);

    aggregator_array_destroy(&arr);
    CHECK(arr == NULL, "destroy: pointer set to NULL on first call");

    /* Second call on NULL pointer must not crash */
    aggregator_array_destroy(&arr);
    CHECK(arr == NULL, "destroy: safe to call again on NULL pointer");

    /* NULL ptr-to-ptr */
    aggregator_array_destroy(NULL);
    CHECK(1, "destroy: safe to call with NULL ptr-to-ptr");
}

/* =========================================================================
 * §11 API safety and empty-state behavior
 * ========================================================================= */

static void test_api_safety(void)
{
    aggregator_array_config_t cfg;
    aggregator_array_t *arr;
    kv_pair_t pair = {7, 3};
    kv_pair_t buf[2];

    printf("\n=== API safety and empty-state behavior ===\n");

    memset(&cfg, 0, sizeof(cfg));
    cfg.type = AGGR_HASHMAP_UNLIMITED;
    cfg.nrows = 2;
    cfg.ncols = 2;
    cfg.reduce_fn = add_fn;
    cfg.hm_num_buckets = 31;

    arr = aggregator_array_init(&cfg);
    assert(arr);

    CHECK(aggregator_array_is_empty(arr, 0, 0) == 1,
        "fresh cell reports empty");
    CHECK(aggregator_array_is_empty(arr, -1, 0) == 1,
        "invalid negative row treated as empty");
    CHECK(aggregator_array_is_empty(arr, 0, 9) == 1,
        "invalid column treated as empty");

    CHECK(aggregator_array_insert(NULL, 0, 0, &pair, 1, 1.0) == 0,
        "insert on NULL array returns 0");
    CHECK(aggregator_array_insert(arr, 0, 0, NULL, 1, 1.0) == 0,
        "insert with NULL base returns 0");
    CHECK(aggregator_array_insert(arr, 0, 0, &pair, 0, 1.0) == 0,
        "insert with n=0 returns 0");
    CHECK(aggregator_array_insert(arr, 3, 0, &pair, 1, 1.0) == 0,
        "insert with invalid row returns 0");

    CHECK(aggregator_array_dump(NULL, 0, 0, buf, 2) == 0,
        "dump on NULL array returns 0");
    CHECK(aggregator_array_dump(arr, 0, 0, NULL, 2) == 0,
        "dump with NULL buffer returns 0");
    CHECK(aggregator_array_dump(arr, 0, 0, buf, 0) == 0,
        "dump with size=0 returns 0");
    CHECK(aggregator_array_dump(arr, 8, 0, buf, 2) == 0,
        "dump with invalid row returns 0");

    CHECK(aggregator_array_insert(arr, 0, 0, &pair, 1, -1.0) == 1,
        "ratio<0 clamps to zero processed pairs");
    CHECK(pair.key == 7 && pair.val == 3,
        "ratio<0 leaves original pair untouched");
    CHECK(aggregator_array_is_empty(arr, 0, 0) == 1,
        "ratio<0 does not populate aggregator");

    CHECK(aggregator_array_insert(arr, 0, 0, &pair, 1, 2.0) == 0,
        "ratio>1 clamps to all pairs processed");
    CHECK(aggregator_array_is_empty(arr, 0, 0) == 0,
        "cell reports non-empty after successful insert");
    CHECK(aggregator_array_dump(arr, 0, 0, buf, 2) == 1,
        "dump returns inserted entry");
    CHECK(aggregator_array_is_empty(arr, 0, 0) == 1,
        "cell reports empty after dump");

    aggregator_array_destroy(&arr);
}

/* =========================================================================
 * §12 Concurrent same-cell insert / dump stress
 * ========================================================================= */

typedef struct {
    aggregator_array_t *arr;
    int row;
    int col;
    int rounds;
    int block_size;
    int key;
    int val;
    int leftover_total;
} reduce_thread_arg_t;

typedef struct {
    aggregator_array_t *arr;
    int row;
    int col;
    int rounds;
    int block_size;
    kv_pair_t pair_a;
    kv_pair_t pair_b;
    int leftover_total;
} distinct_thread_arg_t;

typedef struct {
    aggregator_array_t *arr;
    int row;
    int col;
    int dump_buf_size;
    int expected_inserters;
    atomic_int *inserters_done;
    int dumped_total;
} dump_thread_arg_t;

static void *reduce_insert_thread_main(void *opaque)
{
    reduce_thread_arg_t *arg = (reduce_thread_arg_t *)opaque;
    kv_pair_t *block = (kv_pair_t *)malloc((size_t)arg->block_size * sizeof(kv_pair_t));
    assert(block);

    for (int i = 0; i < arg->block_size; i++) {
        block[i].key = arg->key;
        block[i].val = arg->val;
    }

    arg->leftover_total = 0;
    for (int r = 0; r < arg->rounds; r++) {
        arg->leftover_total += aggregator_array_insert(
            arg->arr, arg->row, arg->col, block, arg->block_size, 1.0);
        if ((r & 7) == 0) {
            sched_yield();
        }
    }

    free(block);
    return NULL;
}

static void *distinct_insert_thread_main(void *opaque)
{
    distinct_thread_arg_t *arg = (distinct_thread_arg_t *)opaque;
    kv_pair_t *block = (kv_pair_t *)malloc((size_t)arg->block_size * sizeof(kv_pair_t));
    assert(block);

    for (int r = 0; r < arg->rounds; r++) {
        for (int i = 0; i < arg->block_size; i++) {
            block[i] = ((i & 1) == 0) ? arg->pair_a : arg->pair_b;
        }
        arg->leftover_total += aggregator_array_insert(
            arg->arr, arg->row, arg->col, block, arg->block_size, 1.0);
        if ((r & 7) == 0) {
            sched_yield();
        }
    }

    free(block);
    return NULL;
}

static void *dump_thread_main(void *opaque)
{
    dump_thread_arg_t *arg = (dump_thread_arg_t *)opaque;
    kv_pair_t *buf = (kv_pair_t *)malloc((size_t)arg->dump_buf_size * sizeof(kv_pair_t));
    assert(buf);

    arg->dumped_total = 0;
    for (;;) {
        int got = aggregator_array_dump(
            arg->arr, arg->row, arg->col, buf, arg->dump_buf_size);
        if (got > 0) {
            arg->dumped_total += total_val_sum(buf, got);
            continue;
        }
        if (atomic_load(arg->inserters_done) == arg->expected_inserters
            && aggregator_array_is_empty(arg->arr, arg->row, arg->col)) {
            break;
        }
        sched_yield();
    }

    free(buf);
    return NULL;
}

static aggregator_array_config_t make_concurrent_cfg(aggregator_type_t type, int distinct_mode)
{
    aggregator_array_config_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.type = type;
    cfg.op_mode = distinct_mode ? AGGR_OP_DISTINCT : AGGR_OP_REDUCE;
    cfg.nrows = 1;
    cfg.ncols = 1;
    cfg.reduce_fn = add_fn;
    cfg.hm_num_buckets = 31;
    cfg.hm_max_entries = 2;
    cfg.arr_table_size = 17;
    cfg.cms_depth = 2;
    cfg.cms_width = 64;
    cfg.cms_aging_interval = 0;
    cfg.cms_estimate_interval = 1;
    cfg.gcms_depth = 2;
    cfg.gcms_width = 64;
    cfg.gcms_aging_interval = 0;
    cfg.gcms_estimate_interval = 1;
    return cfg;
}

static void test_concurrent_reduce_same_cell(aggregator_type_t type, const char *name)
{
    enum { THREADS = 8, ROUNDS = 256, BLOCK = 32, HOT_KEY = 12345 };
    aggregator_array_config_t cfg = make_concurrent_cfg(type, 0);
    aggregator_array_t *arr;
    pthread_t tids[THREADS];
    reduce_thread_arg_t args[THREADS];
    kv_pair_t *dumped;
    int dump_n;
    int leftover_total = 0;
    int expected_total = THREADS * ROUNDS * BLOCK;
    char msg[128];

    printf("\n=== concurrent same-cell reduce: %s ===\n", name);

    arr = aggregator_array_init(&cfg);
    assert(arr);

    for (int i = 0; i < THREADS; i++) {
        args[i].arr = arr;
        args[i].row = 0;
        args[i].col = 0;
        args[i].rounds = ROUNDS;
        args[i].block_size = BLOCK;
        args[i].key = HOT_KEY;
        args[i].val = 1;
        args[i].leftover_total = 0;
        assert(pthread_create(&tids[i], NULL, reduce_insert_thread_main, &args[i]) == 0);
    }
    for (int i = 0; i < THREADS; i++) {
        pthread_join(tids[i], NULL);
        leftover_total += args[i].leftover_total;
    }

    snprintf(msg, sizeof(msg), "%s concurrent reduce: no leftovers on hot key", name);
    CHECK(leftover_total == 0, msg);

    dumped = drain(arr, 0, 0, &dump_n);
    snprintf(msg, sizeof(msg), "%s concurrent reduce: exactly one aggregated key dumped", name);
    CHECK(dump_n == 1, msg);
    snprintf(msg, sizeof(msg), "%s concurrent reduce: total aggregated value matches inserts", name);
    CHECK(sum_for_key(dumped, dump_n, HOT_KEY) == expected_total, msg);
    CHECK(aggregator_array_is_empty(arr, 0, 0) == 1,
        "concurrent reduce: cell empty after drain");

    free(dumped);
    aggregator_array_destroy(&arr);
}

static void test_concurrent_distinct_same_cell(aggregator_type_t type, const char *name)
{
    enum { THREADS = 8, ROUNDS = 128, BLOCK = 16 };
    aggregator_array_config_t cfg = make_concurrent_cfg(type, 1);
    aggregator_array_t *arr;
    pthread_t tids[THREADS];
    distinct_thread_arg_t args[THREADS];
    kv_pair_t *dumped;
    int dump_n;
    int leftover_total = 0;
    char msg[128];

    printf("\n=== concurrent same-cell distinct: %s ===\n", name);

    arr = aggregator_array_init(&cfg);
    assert(arr);

    for (int i = 0; i < THREADS; i++) {
        args[i].arr = arr;
        args[i].row = 0;
        args[i].col = 0;
        args[i].rounds = ROUNDS;
        args[i].block_size = BLOCK;
        args[i].pair_a = (kv_pair_t){77, 1001};
        args[i].pair_b = (kv_pair_t){77, 1002};
        args[i].leftover_total = 0;
        assert(pthread_create(&tids[i], NULL, distinct_insert_thread_main, &args[i]) == 0);
    }
    for (int i = 0; i < THREADS; i++) {
        pthread_join(tids[i], NULL);
        leftover_total += args[i].leftover_total;
    }

    snprintf(msg, sizeof(msg), "%s concurrent distinct: no leftovers with roomy table", name);
    CHECK(leftover_total == 0, msg);

    dumped = drain(arr, 0, 0, &dump_n);
    snprintf(msg, sizeof(msg), "%s concurrent distinct: exactly two unique pairs dumped", name);
    CHECK(dump_n == 2, msg);
    snprintf(msg, sizeof(msg), "%s concurrent distinct: pair A stored once", name);
    CHECK(count_exact_pair(dumped, dump_n, 77, 1001) == 1, msg);
    snprintf(msg, sizeof(msg), "%s concurrent distinct: pair B stored once", name);
    CHECK(count_exact_pair(dumped, dump_n, 77, 1002) == 1, msg);

    free(dumped);
    aggregator_array_destroy(&arr);
}

static void test_concurrent_insert_dump_overlap(aggregator_type_t type, const char *name)
{
    enum { THREADS = 4, ROUNDS = 256, BLOCK = 16, HOT_KEY = 9090 };
    aggregator_array_config_t cfg = make_concurrent_cfg(type, 0);
    aggregator_array_t *arr;
    pthread_t inserter_tids[THREADS];
    pthread_t dumper_tid;
    reduce_thread_arg_t inserter_args[THREADS];
    dump_thread_arg_t dump_arg;
    atomic_int inserters_done;
    kv_pair_t final_buf[2];
    int final_got;
    int leftover_total = 0;
    int expected_total = THREADS * ROUNDS * BLOCK;
    char msg[128];

    printf("\n=== concurrent insert/dump overlap: %s ===\n", name);

    arr = aggregator_array_init(&cfg);
    assert(arr);

    atomic_init(&inserters_done, 0);
    dump_arg.arr = arr;
    dump_arg.row = 0;
    dump_arg.col = 0;
    dump_arg.dump_buf_size = 2;
    dump_arg.expected_inserters = THREADS;
    dump_arg.inserters_done = &inserters_done;
    dump_arg.dumped_total = 0;
    assert(pthread_create(&dumper_tid, NULL, dump_thread_main, &dump_arg) == 0);

    for (int i = 0; i < THREADS; i++) {
        inserter_args[i].arr = arr;
        inserter_args[i].row = 0;
        inserter_args[i].col = 0;
        inserter_args[i].rounds = ROUNDS;
        inserter_args[i].block_size = BLOCK;
        inserter_args[i].key = HOT_KEY;
        inserter_args[i].val = 1;
        inserter_args[i].leftover_total = 0;
        assert(pthread_create(&inserter_tids[i], NULL, reduce_insert_thread_main,
            &inserter_args[i]) == 0);
    }

    for (int i = 0; i < THREADS; i++) {
        pthread_join(inserter_tids[i], NULL);
        leftover_total += inserter_args[i].leftover_total;
        atomic_fetch_add(&inserters_done, 1);
    }
    pthread_join(dumper_tid, NULL);

    snprintf(msg, sizeof(msg), "%s overlap: no leftovers on hot key", name);
    CHECK(leftover_total == 0, msg);
    snprintf(msg, sizeof(msg), "%s overlap: dumper observed full total", name);
    CHECK(dump_arg.dumped_total == expected_total, msg);
    final_got = aggregator_array_dump(arr, 0, 0, final_buf, 2);
    snprintf(msg, sizeof(msg), "%s overlap: no residual entries after dumper exits", name);
    CHECK(final_got == 0, msg);
    CHECK(aggregator_array_is_empty(arr, 0, 0) == 1,
        "overlap: cell empty after concurrent dump stress");

    aggregator_array_destroy(&arr);
}

/* =========================================================================
 * main
 * ========================================================================= */

int main(void)
{
    printf("========================================\n");
    printf(" aggregator_array test suite\n");
    printf("========================================\n");

    test_hashmap_convention();
    test_init_destroy();
    test_invalid_init_params();

    test_roundtrip(AGGR_HASHMAP_UNLIMITED, "UNLIMITED", 0);
    test_roundtrip(AGGR_HASHMAP_FLUSH,     "FLUSH",     128);
    test_roundtrip(AGGR_ARRAY_FIFO,        "FIFO",      0);
    test_roundtrip(AGGR_ARRAY_CMS,         "CMS",       0);
    test_roundtrip(AGGR_ARRAY_GLOBAL_CMS,  "GLOBAL_CMS",0);
    test_distinct_roundtrip(AGGR_HASHMAP_UNLIMITED, "UNLIMITED");
    test_distinct_roundtrip(AGGR_ARRAY_FIFO, "FIFO");
    test_distinct_roundtrip(AGGR_ARRAY_CMS, "CMS");
    test_distinct_roundtrip(AGGR_ARRAY_GLOBAL_CMS, "GLOBAL_CMS");
    test_distinct_limited_hashmaps();

    test_ratio();
    test_stable_rejection();
    test_flush();

    test_array_eviction(AGGR_ARRAY_FIFO,       "FIFO");
    test_array_eviction(AGGR_ARRAY_CMS,        "CMS");
    test_array_eviction(AGGR_ARRAY_GLOBAL_CMS, "GLOBAL_CMS");
    test_global_cms_split_by_rid();

    test_2d_array();
    test_auto_size();
    test_destroy_safety();
    test_api_safety();

    test_concurrent_reduce_same_cell(AGGR_HASHMAP_UNLIMITED, "UNLIMITED");
    test_concurrent_reduce_same_cell(AGGR_HASHMAP_STABLE, "STABLE");
    test_concurrent_reduce_same_cell(AGGR_HASHMAP_FLUSH, "FLUSH");
    test_concurrent_reduce_same_cell(AGGR_ARRAY_FIFO, "FIFO");
    test_concurrent_reduce_same_cell(AGGR_ARRAY_CMS, "CMS");
    test_concurrent_reduce_same_cell(AGGR_ARRAY_GLOBAL_CMS, "GLOBAL_CMS");

    test_concurrent_distinct_same_cell(AGGR_HASHMAP_UNLIMITED, "UNLIMITED");
    test_concurrent_distinct_same_cell(AGGR_HASHMAP_STABLE, "STABLE");
    test_concurrent_distinct_same_cell(AGGR_HASHMAP_FLUSH, "FLUSH");
    test_concurrent_distinct_same_cell(AGGR_ARRAY_FIFO, "FIFO");
    test_concurrent_distinct_same_cell(AGGR_ARRAY_CMS, "CMS");
    test_concurrent_distinct_same_cell(AGGR_ARRAY_GLOBAL_CMS, "GLOBAL_CMS");

    test_concurrent_insert_dump_overlap(AGGR_HASHMAP_UNLIMITED, "UNLIMITED");
    test_concurrent_insert_dump_overlap(AGGR_HASHMAP_STABLE, "STABLE");
    test_concurrent_insert_dump_overlap(AGGR_HASHMAP_FLUSH, "FLUSH");
    test_concurrent_insert_dump_overlap(AGGR_ARRAY_FIFO, "FIFO");
    test_concurrent_insert_dump_overlap(AGGR_ARRAY_CMS, "CMS");
    test_concurrent_insert_dump_overlap(AGGR_ARRAY_GLOBAL_CMS, "GLOBAL_CMS");

    printf("\n========================================\n");
    printf(" Results: %d passed, %d failed\n", g_pass, g_fail);
    printf("========================================\n");
    return g_fail ? 1 : 0;
}
