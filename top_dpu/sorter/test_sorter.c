#include "timsort.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <stdint.h>

/* =========================================================================
 * Mini test framework
 * ========================================================================= */

static int tests_run    = 0;
static int tests_passed = 0;
static int tests_failed = 0;

#define ASSERT(cond, msg) do {                                          \
    tests_run++;                                                        \
    if (!(cond)) {                                                      \
        tests_failed++;                                                 \
        fprintf(stderr, "  FAIL [%s:%d] %s\n", __FILE__, __LINE__, msg); \
    } else {                                                            \
        tests_passed++;                                                 \
    }                                                                   \
} while (0)

static void test_start(const char *name)
{
    printf("[ TEST ] %s\n", name);
}

static void test_done(void)
{
    if (tests_failed == 0)
        printf("  PASS\n");
}

static void test_api_safety(void)
{
    test_start("API safety");

    kv_pair_t pair = { 1, 1 };
    size_t count = 123;
    tim_sorter_t *s = sorter_create();

    ASSERT(sorter_submit(NULL, &pair, 1) == -1, "submit rejects NULL sorter");
    ASSERT(sorter_submit(s, NULL, 1) == -1, "submit rejects NULL data");
    ASSERT(sorter_submit(NULL, NULL, 0) == 0, "zero-count submit is a no-op");
    ASSERT(sorter_submit_sorted(NULL, &pair, 1) == -1, "submit_sorted rejects NULL sorter");
    ASSERT(sorter_submit_sorted(s, NULL, 1) == -1, "submit_sorted rejects NULL data");

    sorter_merge_intermediate(NULL);
    ASSERT(sorter_merge_final(NULL, &count) == NULL, "merge_final(NULL) returns NULL");
    ASSERT(count == 0, "merge_final(NULL) clears out_count");

    sorter_destroy(s);
    sorter_destroy(NULL);
    test_done();
}

/* =========================================================================
 * Helpers
 * ========================================================================= */

/* Return 1 if pairs[0..n) is sorted by key ascending. */
static int is_sorted(const kv_pair_t *pairs, size_t n)
{
    for (size_t i = 1; i < n; i++)
        if (pairs[i].key < pairs[i - 1].key)
            return 0;
    return 1;
}

/* Check stability: equal-key elements appear in original relative order.
 * Assumes `orig` carries values 0..n-1 as serial ranks.
 * Equal-key elements must appear with non-decreasing values in `sorted`. */
static int is_stable(const kv_pair_t *orig, size_t n,
                     const kv_pair_t *sorted, size_t m)
{
    if (n != m) return 0;
    /* Walk sorted; for each group of equal keys, verify values are increasing */
    for (size_t i = 1; i < m; i++) {
        if (sorted[i].key == sorted[i - 1].key &&
            sorted[i].val < sorted[i - 1].val)
            return 0;
    }
    (void)orig;
    return 1;
}

/* Simple LCG random number generator (reproducible, no stdlib state) */
typedef struct { uint32_t state; } Rng;
static Rng rng_new(uint32_t seed) { Rng r; r.state = seed ? seed : 1; return r; }
static uint32_t rng_next(Rng *r)
{
    r->state = r->state * 1664525u + 1013904223u;
    return r->state;
}
/* Random non-negative int32_t */
static int32_t rng_key(Rng *r) { return (int32_t)(rng_next(r) & 0x7FFFFFFFu); }

/* wall-clock seconds */
static double now_sec(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec * 1e-9;
}

/* =========================================================================
 * Test 1: empty input
 * ========================================================================= */

static void test_empty(void)
{
    test_start("empty input");
    tim_sorter_t *s = sorter_create();
    ASSERT(s != NULL, "sorter_create");

    size_t cnt = 99;
    kv_pair_t *r = sorter_merge_final(s, &cnt);
    ASSERT(r == NULL, "final merge of empty sorter returns NULL");
    ASSERT(cnt == 0,  "out_count is 0");

    /* Sorter should be usable after final merge on empty input */
    kv_pair_t one = { 1, 42 };
    ASSERT(sorter_submit(s, &one, 1) == 0, "submit after empty final merge");
    r = sorter_merge_final(s, &cnt);
    ASSERT(r != NULL && cnt == 1 && r[0].key == 1, "single element after reset");
    free(r);

    sorter_destroy(s);
    test_done();
}

/* =========================================================================
 * Test 2: single element
 * ========================================================================= */

static void test_single(void)
{
    test_start("single element");
    tim_sorter_t *s    = sorter_create();
    kv_pair_t kv = { 42, 7 };
    ASSERT(sorter_submit(s, &kv, 1) == 0, "submit");
    size_t cnt;
    kv_pair_t *r = sorter_merge_final(s, &cnt);
    ASSERT(r != NULL,           "result not NULL");
    ASSERT(cnt == 1,            "count == 1");
    ASSERT(r[0].key   == 42,   "key correct");
    ASSERT(r[0].val == 7,    "value correct");
    free(r);
    sorter_destroy(s);
    test_done();
}

/* =========================================================================
 * Test 3: pre-sorted ascending
 * ========================================================================= */

static void test_presorted_ascending(void)
{
    test_start("pre-sorted ascending (10 000 elements)");
    const size_t N = 10000;
    kv_pair_t *data = (kv_pair_t *)malloc(N * sizeof(kv_pair_t));
    for (size_t i = 0; i < N; i++) { data[i].key = (int32_t)i; data[i].val = (int32_t)i; }

    tim_sorter_t *s = sorter_create();
    ASSERT(sorter_submit(s, data, N) == 0, "submit");
    size_t cnt;
    kv_pair_t *r = sorter_merge_final(s, &cnt);
    ASSERT(cnt == N,           "count");
    ASSERT(is_sorted(r, cnt), "sorted");
    free(r);
    free(data);
    sorter_destroy(s);
    test_done();
}

/* =========================================================================
 * Test 4: reverse-sorted
 * ========================================================================= */

static void test_reverse_sorted(void)
{
    test_start("reverse-sorted (10 000 elements)");
    const size_t N = 10000;
    kv_pair_t *data = (kv_pair_t *)malloc(N * sizeof(kv_pair_t));
    for (size_t i = 0; i < N; i++) {
        data[i].key   = (int32_t)(N - 1 - i);
        data[i].val = (int32_t)i;
    }

    tim_sorter_t *s = sorter_create();
    ASSERT(sorter_submit(s, data, N) == 0, "submit");
    size_t cnt;
    kv_pair_t *r = sorter_merge_final(s, &cnt);
    ASSERT(cnt == N,           "count");
    ASSERT(is_sorted(r, cnt), "sorted");
    free(r);
    free(data);
    sorter_destroy(s);
    test_done();
}

/* =========================================================================
 * Test 5: random data, single block
 * ========================================================================= */

static void test_random_single(void)
{
    test_start("random, single block (100 000 elements)");
    const size_t N = 100000;
    Rng rng = rng_new(0xDEADBEEF);
    kv_pair_t *data = (kv_pair_t *)malloc(N * sizeof(kv_pair_t));
    for (size_t i = 0; i < N; i++) {
        data[i].key   = rng_key(&rng);
        data[i].val = (int32_t)i;
    }

    tim_sorter_t *s = sorter_create();
    ASSERT(sorter_submit(s, data, N) == 0, "submit");
    size_t cnt;
    kv_pair_t *r = sorter_merge_final(s, &cnt);
    ASSERT(cnt == N,           "count");
    ASSERT(is_sorted(r, cnt), "sorted");
    free(r);
    free(data);
    sorter_destroy(s);
    test_done();
}

/* =========================================================================
 * Test 6: duplicate keys — stability check
 * ========================================================================= */

static void test_stability(void)
{
    test_start("duplicate keys — stability (1 000 elements, all key=0)");
    const size_t N = 1000;
    kv_pair_t *data = (kv_pair_t *)malloc(N * sizeof(kv_pair_t));
    for (size_t i = 0; i < N; i++) { data[i].key = 0; data[i].val = (int32_t)i; }

    tim_sorter_t *s = sorter_create();
    ASSERT(sorter_submit(s, data, N) == 0, "submit");
    size_t cnt;
    kv_pair_t *r = sorter_merge_final(s, &cnt);
    ASSERT(cnt == N,                  "count");
    ASSERT(is_sorted(r, cnt),        "sorted");
    ASSERT(is_stable(data, N, r, cnt), "stable");
    free(r);
    free(data);
    sorter_destroy(s);
    test_done();
}

/* =========================================================================
 * Test 7: interleaved submit / merge — state machine + ownership
 * ========================================================================= */

static void test_interleaved(void)
{
    test_start("interleaved submit/merge (4 blocks, intermediate + final)");
    const size_t BS = 500;
    Rng rng = rng_new(12345);
    tim_sorter_t *s = sorter_create();

    /* Round 1: submit A + B, intermediate merge */
    kv_pair_t *a = (kv_pair_t *)malloc(BS * sizeof(kv_pair_t));
    kv_pair_t *b = (kv_pair_t *)malloc(BS * sizeof(kv_pair_t));
    for (size_t i = 0; i < BS; i++) { a[i].key = rng_key(&rng); a[i].val = (int32_t)i; }
    for (size_t i = 0; i < BS; i++) { b[i].key = rng_key(&rng); b[i].val = (int32_t)i; }

    ASSERT(sorter_submit(s, a, BS) == 0, "submit A");
    ASSERT(sorter_submit(s, b, BS) == 0, "submit B");
    sorter_merge_intermediate(s);

    /* Round 2: submit C + D, final merge */
    kv_pair_t *c = (kv_pair_t *)malloc(BS * sizeof(kv_pair_t));
    kv_pair_t *d = (kv_pair_t *)malloc(BS * sizeof(kv_pair_t));
    for (size_t i = 0; i < BS; i++) { c[i].key = rng_key(&rng); c[i].val = (int32_t)i; }
    for (size_t i = 0; i < BS; i++) { d[i].key = rng_key(&rng); d[i].val = (int32_t)i; }

    ASSERT(sorter_submit(s, c, BS) == 0, "submit C");
    ASSERT(sorter_submit(s, d, BS) == 0, "submit D");

    size_t cnt;
    kv_pair_t *r = sorter_merge_final(s, &cnt);
    ASSERT(r   != NULL,          "result not NULL");
    ASSERT(cnt == 4 * BS,        "total count == 2000");
    ASSERT(is_sorted(r, cnt),   "sorted");

    /* Sorter should be fully reset — reusable */
    kv_pair_t one = { 99, 1 };
    ASSERT(sorter_submit(s, &one, 1) == 0, "submit after final merge (reset)");
    size_t cnt2;
    kv_pair_t *r2 = sorter_merge_final(s, &cnt2);
    ASSERT(cnt2 == 1 && r2 && r2[0].key == 99, "sorter reusable after final merge");

    free(r); free(r2);
    free(a); free(b); free(c); free(d);
    sorter_destroy(s);
    test_done();
}

/* =========================================================================
 * Test 8: 1 000 single-element blocks (heap edge cases)
 * ========================================================================= */

static void test_many_single_blocks(void)
{
    test_start("1 000 single-element blocks");
    Rng rng = rng_new(99999);
    tim_sorter_t *s = sorter_create();

    for (int i = 0; i < 1000; i++) {
        kv_pair_t kv = { (int32_t)(rng_key(&rng) % 100), i };
        ASSERT(sorter_submit(s, &kv, 1) == 0, "submit single");
    }

    size_t cnt;
    kv_pair_t *r = sorter_merge_final(s, &cnt);
    ASSERT(cnt == 1000,        "count");
    ASSERT(is_sorted(r, cnt), "sorted");
    free(r);
    sorter_destroy(s);
    test_done();
}

/* =========================================================================
 * Test 9: two-phase large merge (5×200K → intermediate, 5×200K → final)
 * ========================================================================= */

static void test_large_two_phase(void)
{
    test_start("two-phase large merge (10×200K = 2M elements)");
    const size_t BS = 200000;
    const int    NB = 10;
    Rng rng = rng_new(0xCAFEBABE);
    tim_sorter_t *s = sorter_create();

    kv_pair_t *buf = (kv_pair_t *)malloc(BS * sizeof(kv_pair_t));

    /* Phase 1 */
    for (int b = 0; b < NB / 2; b++) {
        for (size_t i = 0; i < BS; i++) { buf[i].key = rng_key(&rng); buf[i].val = (int32_t)i; }
        ASSERT(sorter_submit(s, buf, BS) == 0, "submit phase1");
    }
    sorter_merge_intermediate(s);

    /* Phase 2 */
    for (int b = 0; b < NB / 2; b++) {
        for (size_t i = 0; i < BS; i++) { buf[i].key = rng_key(&rng); buf[i].val = (int32_t)i; }
        ASSERT(sorter_submit(s, buf, BS) == 0, "submit phase2");
    }

    size_t cnt;
    kv_pair_t *r = sorter_merge_final(s, &cnt);
    ASSERT(cnt == (size_t)(NB) * BS, "total count");
    ASSERT(is_sorted(r, cnt),        "sorted");
    free(r);
    free(buf);
    sorter_destroy(s);
    test_done();
}

/* =========================================================================
 * Test 10: blocks at MIN_RUN boundary sizes
 * ========================================================================= */

static void test_min_run_boundaries(void)
{
    test_start("MIN_RUN boundary block sizes");
    static const size_t SIZES[] = { 1, 2, 31, 32, 33, 63, 64, 65, 127, 128, 129 };
    const size_t NSIZES = sizeof(SIZES) / sizeof(SIZES[0]);

    Rng rng = rng_new(777);
    tim_sorter_t *s = sorter_create();
    size_t total_expected = 0;

    kv_pair_t *buf = (kv_pair_t *)malloc(200 * sizeof(kv_pair_t));
    for (size_t si = 0; si < NSIZES; si++) {
        size_t sz = SIZES[si];
        for (size_t i = 0; i < sz; i++) { buf[i].key = rng_key(&rng); buf[i].val = (int32_t)i; }
        ASSERT(sorter_submit(s, buf, sz) == 0, "submit boundary block");
        total_expected += sz;
    }
    free(buf);

    size_t cnt;
    kv_pair_t *r = sorter_merge_final(s, &cnt);
    ASSERT(cnt == total_expected, "total count");
    ASSERT(is_sorted(r, cnt),    "sorted");
    free(r);
    sorter_destroy(s);
    test_done();
}

/* =========================================================================
 * Benchmark
 * ========================================================================= */

static void benchmark(void)
{
    printf("\n[ BENCH ] 10 blocks × 1M pairs (10M total)\n");

    const size_t BLOCK_SIZE = 1000000;
    const int    N_BLOCKS   = 10;

    Rng rng = rng_new(0xBEEFCAFE);
    kv_pair_t *data[10];
    for (int b = 0; b < N_BLOCKS; b++) {
        data[b] = (kv_pair_t *)malloc(BLOCK_SIZE * sizeof(kv_pair_t));
        for (size_t i = 0; i < BLOCK_SIZE; i++) {
            data[b][i].key   = rng_key(&rng);
            data[b][i].val = (int32_t)i;
        }
    }

    tim_sorter_t *s = sorter_create();
    double t0 = now_sec();

    /* Phase 1: submit 5 blocks, intermediate merge */
    for (int b = 0; b < 5; b++)
        sorter_submit(s, data[b], BLOCK_SIZE);
    sorter_merge_intermediate(s);

    double t1 = now_sec();
    printf("  Phase 1 (5×1M submit + intermediate merge):  %.3f s\n", t1 - t0);

    /* Phase 2: submit 5 more blocks, final merge */
    for (int b = 5; b < N_BLOCKS; b++)
        sorter_submit(s, data[b], BLOCK_SIZE);
    size_t cnt;
    kv_pair_t *result = sorter_merge_final(s, &cnt);

    double t2 = now_sec();
    printf("  Phase 2 (5×1M submit + final merge):         %.3f s\n", t2 - t1);
    printf("  Total:                                        %.3f s\n", t2 - t0);
    printf("  Throughput:                                   %.1f M pairs/s\n",
           (double)(N_BLOCKS) / (t2 - t0));

    ASSERT(cnt == (size_t)N_BLOCKS * BLOCK_SIZE, "benchmark: total count");
    ASSERT(is_sorted(result, cnt),               "benchmark: sorted");

    /* Verify sorter is reset and reusable */
    kv_pair_t one = { 5, 5 };
    ASSERT(sorter_submit(s, &one, 1) == 0, "benchmark: sorter reusable after final");
    size_t cnt2;
    kv_pair_t *r2 = sorter_merge_final(s, &cnt2);
    ASSERT(cnt2 == 1, "benchmark: reuse gives 1 element");
    free(r2);

    free(result);
    for (int b = 0; b < N_BLOCKS; b++) free(data[b]);
    sorter_destroy(s);
}

/* =========================================================================
 * main
 * ========================================================================= */

int main(void)
{
    printf("=== Timsort KV Sorter — Test Suite ===\n\n");

    test_api_safety();
    test_empty();
    test_single();
    test_presorted_ascending();
    test_reverse_sorted();
    test_random_single();
    test_stability();
    test_interleaved();
    test_many_single_blocks();
    test_large_two_phase();
    test_min_run_boundaries();

    printf("\n--- Results: %d/%d passed", tests_passed, tests_run);
    if (tests_failed > 0)
        printf(", %d FAILED", tests_failed);
    printf(" ---\n");

    benchmark();

    printf("\n=== Done ===\n");
    return tests_failed ? 1 : 0;
}
