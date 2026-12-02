#include <aggregator/atomic_cms.h>

#include <stdatomic.h>
#include <stdlib.h>
#include <stdint.h>

/* ========================================================================= */
/* xxHash32 (self-contained integer variant — same seed scheme as the rest)  */
/* ========================================================================= */

static uint32_t xxhash32_rotl(uint32_t x, int r)
{
    return (x << r) | (x >> (32 - r));
}

static uint32_t xxhash32(uint32_t key, uint32_t seed)
{
    static const uint32_t P2 = 0x85EBCA77u;
    static const uint32_t P3 = 0xC2B2AE3Du;
    static const uint32_t P4 = 0x27D4EB2Fu;

    uint32_t h = seed + P3 + 4;
    h += key * P3;
    h = xxhash32_rotl(h, 17) * P4;
    h ^= h >> 15;
    h *= P2;
    h ^= h >> 13;
    h *= P3;
    h ^= h >> 16;
    return h;
}

/* ========================================================================= */
/* Atomic CMS internals                                                       */
/* ========================================================================= */

struct atomic_cms {
    int               depth;
    int               width;
    int               aging_interval;   /* 0 = disabled                       */
    _Atomic uint8_t  *counters;         /* flat [depth * width], sat. at 255  */
    _Atomic unsigned  op_count;         /* total increment calls, for aging   */
};

/* ========================================================================= */
/* Lifecycle                                                                  */
/* ========================================================================= */

atomic_cms_t *atomic_cms_create(int depth, int width, int aging_interval)
{
    if (depth <= 0 || width <= 0) return NULL;

    atomic_cms_t *cms = (atomic_cms_t *)malloc(sizeof(atomic_cms_t));
    if (!cms) return NULL;

    size_t n = (size_t)depth * (size_t)width;
    /* calloc zero-initialises, which is a valid initial state for _Atomic uint8_t. */
    cms->counters = (_Atomic uint8_t *)calloc(n, sizeof(_Atomic uint8_t));
    if (!cms->counters) {
        free(cms);
        return NULL;
    }

    cms->depth          = depth;
    cms->width          = width;
    cms->aging_interval = aging_interval > 0 ? aging_interval : 0;
    atomic_init(&cms->op_count, 0u);
    return cms;
}

void atomic_cms_destroy(atomic_cms_t *cms)
{
    if (!cms) return;
    free(cms->counters);
    free(cms);
}

/* ========================================================================= */
/* Internal helpers                                                           */
/* ========================================================================= */

/*
 * Saturating increment of a single counter cell via CAS loop.
 * Retries until either the cell is already at 255 (saturated) or our CAS
 * succeeds.  On spurious CAS failure the updated `old` value is retried.
 */
static void increment_cell(_Atomic uint8_t *cell)
{
    uint8_t old = atomic_load_explicit(cell, memory_order_relaxed);
    while (old < 255) {
        if (atomic_compare_exchange_weak_explicit(
                cell, &old, (uint8_t)(old + 1u),
                memory_order_relaxed, memory_order_relaxed))
            break;
        /* CAS failed: old was updated with the current value; retry. */
    }
}

/*
 * Aging: halve every counter cell via CAS loop.
 *
 * A concurrent increment racing with this function will cause the CAS to fail
 * and retry with the freshly incremented value.  The result is (incremented +
 * 1) >> 1 rather than silently dropping the increment, which is the correct
 * behaviour for an approximate frequency estimator.
 */
static void do_age(atomic_cms_t *cms)
{
    int n = cms->depth * cms->width;
    for (int i = 0; i < n; i++) {
        _Atomic uint8_t *cell = &cms->counters[i];
        uint8_t old = atomic_load_explicit(cell, memory_order_relaxed);
        uint8_t half;
        do {
            half = old >> 1;
        } while (!atomic_compare_exchange_weak_explicit(
                     cell, &old, half,
                     memory_order_relaxed, memory_order_relaxed));
    }
}

/* Compute the column index for a given key and CMS row. */
static inline int cms_col(const atomic_cms_t *cms, uint32_t key, int row)
{
    uint32_t seed = (uint32_t)row * 0x9e3779b9u;
    return (int)(xxhash32(key, seed) % (uint32_t)cms->width);
}

/* ========================================================================= */
/* Public API                                                                 */
/* ========================================================================= */

void atomic_cms_increment(atomic_cms_t *cms, int key)
{
    for (int i = 0; i < cms->depth; i++) {
        int col = cms_col(cms, (uint32_t)key, i);
        increment_cell(&cms->counters[i * cms->width + col]);
    }

    if (cms->aging_interval > 0) {
        /*
         * atomic_fetch_add returns the value *before* the add; +1 is the new
         * count.  Using unsigned arithmetic ensures the modulo is well-defined
         * after wrap-around (wrap is extremely rare and causes at most one
         * extra age pass).
         */
        unsigned n = atomic_fetch_add_explicit(
                         &cms->op_count, 1u, memory_order_relaxed) + 1u;
        if (n % (unsigned)cms->aging_interval == 0u)
            do_age(cms);
    }
}

uint8_t atomic_cms_estimate(const atomic_cms_t *cms, int key)
{
    uint8_t mn = 255;
    for (int i = 0; i < cms->depth; i++) {
        int col = cms_col(cms, (uint32_t)key, i);
        /*
         * cms->counters is `_Atomic uint8_t *` — accessing an element through
         * a `const atomic_cms_t *` yields an `_Atomic uint8_t` lvalue whose
         * address is `_Atomic uint8_t *` (non-const), so no cast is needed.
         */
        uint8_t v = atomic_load_explicit(
            &cms->counters[i * cms->width + col],
            memory_order_relaxed);
        if (v < mn) mn = v;
    }
    return mn;
}
