#include <aggregator/array_aggregator_shared.h>

#include <stdbool.h>
#include <stdlib.h>
#include <string.h>

/* ========================================================================= */
/* xxHash32 (self-contained integer variant)                                 */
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

static uint32_t pair_hash32(int key, int val)
{
    uint32_t h = xxhash32((uint32_t)key, 0x9e3779b9u);
    return xxhash32((uint32_t)val, h ^ 0x85ebca77u);
}

/* ========================================================================= */
/* Aggregator instance                                                        */
/* ========================================================================= */

typedef struct {
    int  key;
    int  val;
    bool occupied;
} slot_t;

struct array_aggregator_shared {
    int resident_count;
    int           table_size;
    slot_t       *table;
    atomic_cms_t *cms;              /* borrowed reference — not freed on destroy */
    int           estimate_interval;
    int           cms_update_count; /* per-instance sampling counter             */
    int         (*reduce_fn)(int, int);
    pthread_mutex_t lock;
};

/* ========================================================================= */
/* Initialization / Destruction                                               */
/* ========================================================================= */

array_aggregator_shared_t *array_aggregator_shared_init(
    int table_size,
    int (*reduce_fn)(int, int),
    atomic_cms_t *cms,
    int estimate_interval)
{
    array_aggregator_shared_t *agg =
        (array_aggregator_shared_t *)malloc(sizeof(array_aggregator_shared_t));
    if (table_size <= 0) return NULL;
    if (!agg) return NULL;

    agg->table = (slot_t *)calloc((size_t)table_size, sizeof(slot_t));
    if (!agg->table) {
        free(agg);
        return NULL;
    }

    agg->table_size       = table_size;
    agg->reduce_fn        = reduce_fn;
    agg->cms              = cms;
    agg->estimate_interval = estimate_interval > 0 ? estimate_interval : 1;
    agg->cms_update_count = 0;
    agg->resident_count = 0;

    pthread_mutexattr_t attr;
    pthread_mutexattr_init(&attr);
    pthread_mutexattr_settype(&attr, PTHREAD_MUTEX_RECURSIVE);
    pthread_mutex_init(&agg->lock, &attr);
    pthread_mutexattr_destroy(&attr);

    return agg;
}

int array_aggregator_shared_size(array_aggregator_shared_t *agg)
{
    if (!agg) return 0;
    pthread_mutex_lock(&agg->lock);
    int count = agg->resident_count;
    pthread_mutex_unlock(&agg->lock);
    return count;
}

void array_aggregator_shared_destroy(array_aggregator_shared_t *agg)
{
    if (!agg) return;
    pthread_mutex_destroy(&agg->lock);
    free(agg->table);
    /* agg->cms is NOT owned by this aggregator — do not free it. */
    free(agg);
}

/* ========================================================================= */
/* Internal helpers                                                           */
/* ========================================================================= */

static inline int hash_slot(const array_aggregator_shared_t *agg, int key)
{
    return (int)(xxhash32((uint32_t)key, 0) % (uint32_t)agg->table_size);
}

static inline int hash_slot_pair(const array_aggregator_shared_t *agg, int key, int val)
{
    return (int)(pair_hash32(key, val) % (uint32_t)agg->table_size);
}

/*
 * Plain insert / update with FIFO collision eviction.
 * Returns the evicted pair ({-1, 0} when no eviction occurred).
 */
static kv_pair_t insert_no_cms(array_aggregator_shared_t *agg,
    int key, int val, bool do_reduce)
{
    kv_pair_t evicted = {-1, 0};
    int idx = hash_slot(agg, key);
    slot_t *slot = &agg->table[idx];

    if (!slot->occupied) {
        slot->key = key;
        slot->val = val;
        slot->occupied = true;
        ++agg->resident_count;
    } else if (slot->key == key) {
        if (do_reduce && agg->reduce_fn)
            slot->val = agg->reduce_fn(slot->val, val);
        else
            slot->val = val;
    } else {
        /* Collision: FIFO — unconditionally replace. */
        evicted.key = slot->key;
        evicted.val = slot->val;
        slot->key = key;
        slot->val = val;
    }
    return evicted;
}

static kv_pair_t insert_no_cms_distinct(array_aggregator_shared_t *agg,
    int key, int val)
{
    kv_pair_t evicted = {-1, 0};
    int idx = hash_slot_pair(agg, key, val);
    slot_t *slot = &agg->table[idx];

    if (!slot->occupied) {
        slot->key = key;
        slot->val = val;
        slot->occupied = true;
        ++agg->resident_count;
    } else if (slot->key == key && slot->val == val) {
        return evicted;
    } else {
        evicted.key = slot->key;
        evicted.val = slot->val;
        slot->key = key;
        slot->val = val;
    }
    return evicted;
}

/*
 * Conditionally increment the shared CMS (per-instance sampling).
 * Called under the aggregator's own lock; the CMS increment itself is
 * lock-free and safe to call concurrently from other aggregators.
 */
static void maybe_update_cms(array_aggregator_shared_t *agg, uint32_t token)
{
    /* agg->cms != NULL is guaranteed by the caller. */
    agg->cms_update_count++;
    if (agg->cms_update_count >= agg->estimate_interval) {
        agg->cms_update_count = 0;
        atomic_cms_increment(agg->cms, (int)token);
    }
}

/*
 * Insert / update with CMS-based eviction.
 * maybe_update_cms() MUST be called exactly once before this function so that
 * the incoming key's frequency has been recorded before the comparison.
 */
static kv_pair_t insert_with_cms(array_aggregator_shared_t *agg,
    int key, int val, bool do_reduce)
{
    kv_pair_t evicted = {-1, 0};
    int idx = hash_slot(agg, key);
    slot_t *slot = &agg->table[idx];

    if (!slot->occupied) {
        slot->key = key;
        slot->val = val;
        slot->occupied = true;
        ++agg->resident_count;
    } else if (slot->key == key) {
        if (do_reduce && agg->reduce_fn)
            slot->val = agg->reduce_fn(slot->val, val);
        else
            slot->val = val;
    } else {
        /* Collision: compare CMS frequency estimates. */
        uint8_t freq_in = atomic_cms_estimate(agg->cms, key);
        uint8_t freq_ex = atomic_cms_estimate(agg->cms, slot->key);
        if (freq_in > freq_ex) {
            /* Incoming key is hotter — evict the existing one. */
            evicted.key = slot->key;
            evicted.val = slot->val;
            slot->key = key;
            slot->val = val;
        } else {
            /* Incoming key is colder or tied — discard it. */
            evicted.key = key;
            evicted.val = val;
        }
    }
    return evicted;
}

static kv_pair_t insert_with_cms_distinct(array_aggregator_shared_t *agg,
    int key, int val)
{
    kv_pair_t evicted = {-1, 0};
    uint32_t token = pair_hash32(key, val);
    int idx = hash_slot_pair(agg, key, val);
    slot_t *slot = &agg->table[idx];

    if (!slot->occupied) {
        slot->key = key;
        slot->val = val;
        slot->occupied = true;
        ++agg->resident_count;
    } else if (slot->key == key && slot->val == val) {
        return evicted;
    } else {
        uint8_t freq_in = atomic_cms_estimate(agg->cms, (int)token);
        uint8_t freq_ex = atomic_cms_estimate(agg->cms,
            (int)pair_hash32(slot->key, slot->val));
        if (freq_in > freq_ex) {
            evicted.key = slot->key;
            evicted.val = slot->val;
            slot->key = key;
            slot->val = val;
        } else {
            evicted.key = key;
            evicted.val = val;
        }
    }
    return evicted;
}

/* ========================================================================= */
/* Public API                                                                 */
/* ========================================================================= */

kv_pair_t array_aggregator_shared_reduce(
    array_aggregator_shared_t *agg, int key, int val)
{
    if (!agg || !agg->table) return (kv_pair_t){-1, 0};
    pthread_mutex_lock(&agg->lock);
    kv_pair_t rv = insert_no_cms(agg, key, val, true);
    pthread_mutex_unlock(&agg->lock);
    return rv;
}

kv_pair_t array_aggregator_shared_distinct(
    array_aggregator_shared_t *agg, int key, int val)
{
    if (!agg || !agg->table) return (kv_pair_t){-1, 0};
    pthread_mutex_lock(&agg->lock);
    kv_pair_t rv = insert_no_cms_distinct(agg, key, val);
    pthread_mutex_unlock(&agg->lock);
    return rv;
}

kv_pair_t array_aggregator_shared_reduce_with_eviction(
    array_aggregator_shared_t *agg, int key, int val)
{
    if (!agg || !agg->table) return (kv_pair_t){-1, 0};
    pthread_mutex_lock(&agg->lock);
    kv_pair_t rv;
    if (!agg->cms) {
        rv = insert_no_cms(agg, key, val, true);
    } else {
        maybe_update_cms(agg, key);
        rv = insert_with_cms(agg, key, val, true);
    }
    pthread_mutex_unlock(&agg->lock);
    return rv;
}

kv_pair_t array_aggregator_shared_distinct_with_eviction(
    array_aggregator_shared_t *agg, int key, int val)
{
    if (!agg || !agg->table) return (kv_pair_t){-1, 0};
    pthread_mutex_lock(&agg->lock);
    kv_pair_t rv;
    if (!agg->cms) {
        rv = insert_no_cms_distinct(agg, key, val);
    } else {
        uint32_t token = pair_hash32(key, val);
        maybe_update_cms(agg, token);
        rv = insert_with_cms_distinct(agg, key, val);
    }
    pthread_mutex_unlock(&agg->lock);
    return rv;
}

int array_aggregator_shared_dump_and_delete(
    array_aggregator_shared_t *agg, kv_pair_t *buf, size_t size)
{
    if (!agg || !agg->table || !buf || size == 0) return 0;
    pthread_mutex_lock(&agg->lock);
    int dumped = 0;
    for (int i = 0; i < agg->table_size && (size_t)dumped < size; i++) {
        if (agg->table[i].occupied) {
            buf[dumped].key = agg->table[i].key;
            buf[dumped].val = agg->table[i].val;
            agg->table[i].occupied = false;
            --agg->resident_count;
            dumped++;
        }
    }
    pthread_mutex_unlock(&agg->lock);
    return dumped;
}

int array_aggregator_shared_is_empty(array_aggregator_shared_t *agg)
{
    if (!agg || !agg->table) return 1;
    pthread_mutex_lock(&agg->lock);
    int empty = 1;
    for (int i = 0; i < agg->table_size; i++) {
        if (agg->table[i].occupied) { empty = 0; break; }
    }
    pthread_mutex_unlock(&agg->lock);
    return empty;
}

void array_aggregator_shared_lock(array_aggregator_shared_t *agg)
{
    if (agg) pthread_mutex_lock(&agg->lock);
}

void array_aggregator_shared_unlock(array_aggregator_shared_t *agg)
{
    if (agg) pthread_mutex_unlock(&agg->lock);
}
