#include <aggregator/array_aggregator.h>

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
/* Count-Min Sketch                                                           */
/* ========================================================================= */

typedef struct {
    int depth;
    int width;
    uint8_t *counters; /* flat array of depth * width, saturating at 255 */
} cms_t;

static cms_t *cms_create(int depth, int width)
{
    cms_t *cms = (cms_t *)malloc(sizeof(cms_t));
    if (!cms) return NULL;
    cms->depth = depth;
    cms->width = width;
    cms->counters = (uint8_t *)calloc((size_t)depth * (size_t)width,
        sizeof(uint8_t));
    if (!cms->counters) {
        free(cms);
        return NULL;
    }
    return cms;
}

static void cms_destroy(cms_t *cms)
{
    if (!cms) return;
    free(cms->counters);
    free(cms);
}

static void cms_increment(cms_t *cms, uint32_t token)
{
    for (int i = 0; i < cms->depth; i++) {
        uint32_t seed = (uint32_t)i * 0x9e3779b9u;
        int col = (int)(xxhash32(token, seed) % (uint32_t)cms->width);
        uint8_t *c = &cms->counters[i * cms->width + col];
        if (*c < 255) (*c)++;
    }
}

static uint8_t cms_estimate(const cms_t *cms, uint32_t token)
{
    uint8_t mn = 255;
    for (int i = 0; i < cms->depth; i++) {
        uint32_t seed = (uint32_t)i * 0x9e3779b9u;
        int col = (int)(xxhash32(token, seed) % (uint32_t)cms->width);
        uint8_t v = cms->counters[i * cms->width + col];
        if (v < mn) mn = v;
    }
    return mn;
}

static void cms_age(cms_t *cms)
{
    for (int i = 0; i < cms->depth * cms->width; i++) {
        cms->counters[i] >>= 1;
    }
}

/* ========================================================================= */
/* Aggregator instance                                                       */
/* ========================================================================= */

typedef struct {
    int key;
    int val;
    bool occupied;
} slot_t;

struct array_aggregator {
    int resident_count;
    int   table_size;
    slot_t *table;
    cms_t  *cms;
    int    aging_interval;
    int    estimate_interval;
    int  (*reduce_fn)(int, int);
    int    insert_count;
    int    cms_update_count;
    pthread_mutex_t lock;
};

/* ========================================================================= */
/* Initialization / Destruction                                               */
/* ========================================================================= */

array_aggregator_t *array_aggregator_init(int table_size, int cms_depth,
    int cms_width, int aging_interval, int (*reduce_fn)(int, int),
    int enable_estimator, int estimate_interval)
{
    array_aggregator_t *agg = (array_aggregator_t *)malloc(sizeof(array_aggregator_t));
    if (table_size <= 0) return NULL;
    if (!agg) return NULL;

    agg->table = (slot_t *)calloc((size_t)table_size, sizeof(slot_t));
    if (!agg->table) {
        free(agg);
        return NULL;
    }
    agg->table_size = table_size;
    agg->reduce_fn = reduce_fn;
    agg->aging_interval = aging_interval;
    agg->estimate_interval = estimate_interval > 0 ? estimate_interval : 1;
    agg->insert_count = 0;
    agg->cms_update_count = 0;
    agg->resident_count = 0;
    agg->cms = NULL;

    if (enable_estimator && cms_depth > 0 && cms_width > 0) {
        agg->cms = cms_create(cms_depth, cms_width);
    }

    pthread_mutexattr_t attr;
    pthread_mutexattr_init(&attr);
    pthread_mutexattr_settype(&attr, PTHREAD_MUTEX_RECURSIVE);
    pthread_mutex_init(&agg->lock, &attr);
    pthread_mutexattr_destroy(&attr);

    (void)cms_depth;
    (void)cms_width;
    (void)aging_interval;
    return agg;
}

int array_aggregator_size(array_aggregator_t *agg)
{
    if (!agg) return 0;
    pthread_mutex_lock(&agg->lock);
    int count = agg->resident_count;
    pthread_mutex_unlock(&agg->lock);
    return count;
}

void array_aggregator_destroy(array_aggregator_t *agg)
{
    if (!agg) return;
    pthread_mutex_destroy(&agg->lock);
    free(agg->table);
    cms_destroy(agg->cms);
    free(agg);
}

/* ========================================================================= */
/* Internal helpers                                                           */
/* ========================================================================= */

static inline int hash_slot(const array_aggregator_t *agg, int key)
{
    return (int)(xxhash32((uint32_t)key, 0) % (uint32_t)agg->table_size);
}

static inline int hash_slot_pair(const array_aggregator_t *agg, int key, int val)
{
    return (int)(pair_hash32(key, val) % (uint32_t)agg->table_size);
}

static kv_pair_t insert_no_cms(array_aggregator_t *agg,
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
        /* Collision: FIFO — unconditionally replace */
        evicted.key = slot->key;
        evicted.val = slot->val;
        slot->key = key;
        slot->val = val;
    }
    return evicted;
}

static kv_pair_t insert_no_cms_distinct(array_aggregator_t *agg, int key, int val)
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

static void maybe_update_cms(array_aggregator_t *agg, uint32_t token)
{
    if (!agg->cms) return;

    agg->cms_update_count++;
    if (agg->cms_update_count >= agg->estimate_interval) {
        agg->cms_update_count = 0;
        cms_increment(agg->cms, token);
    }

    if (agg->aging_interval > 0) {
        agg->insert_count++;
        if (agg->insert_count >= agg->aging_interval) {
            agg->insert_count = 0;
            cms_age(agg->cms);
        }
    }
}

static kv_pair_t insert_with_cms(array_aggregator_t *agg,
    int key, int val, bool do_reduce)
{
    maybe_update_cms(agg, (uint32_t)key);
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
        /* Collision: compare CMS frequency estimates */
        uint8_t freq_in = cms_estimate(agg->cms, (uint32_t)key);
        uint8_t freq_ex = cms_estimate(agg->cms, (uint32_t)slot->key);
        if (freq_in > freq_ex) {
            evicted.key = slot->key;
            evicted.val = slot->val;
            slot->key = key;
            slot->val = val;
        }
        /* else: incoming is colder or equal, discard incoming */
        else {
            evicted.key = key;
            evicted.val = val;
        }
    }
    return evicted;
}

static kv_pair_t insert_with_cms_distinct(array_aggregator_t *agg, int key, int val)
{
    uint32_t token = pair_hash32(key, val);
    kv_pair_t evicted = {-1, 0};
    int idx;
    slot_t *slot;

    maybe_update_cms(agg, token);
    idx = hash_slot_pair(agg, key, val);
    slot = &agg->table[idx];

    if (!slot->occupied) {
        slot->key = key;
        slot->val = val;
        slot->occupied = true;
        ++agg->resident_count;
    } else if (slot->key == key && slot->val == val) {
        return evicted;
    } else {
        uint8_t freq_in = cms_estimate(agg->cms, token);
        uint8_t freq_ex = cms_estimate(agg->cms, pair_hash32(slot->key, slot->val));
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

kv_pair_t array_aggregator_reduce(array_aggregator_t *agg,
    int key, int val)
{
    if (!agg || !agg->table) return (kv_pair_t){-1, 0};
    pthread_mutex_lock(&agg->lock);
    kv_pair_t rv = insert_no_cms(agg, key, val, true);
    pthread_mutex_unlock(&agg->lock);
    return rv;
}

kv_pair_t array_aggregator_distinct(array_aggregator_t *agg,
    int key, int val)
{
    if (!agg || !agg->table) return (kv_pair_t){-1, 0};
    pthread_mutex_lock(&agg->lock);
    kv_pair_t rv = insert_no_cms_distinct(agg, key, val);
    pthread_mutex_unlock(&agg->lock);
    return rv;
}

kv_pair_t array_aggregator_reduce_with_eviction(array_aggregator_t *agg,
    int key, int val)
{
    if (!agg || !agg->table) return (kv_pair_t){-1, 0};
    pthread_mutex_lock(&agg->lock);
    kv_pair_t rv;
    if (!agg->cms) rv = insert_no_cms(agg, key, val, true);
    else rv = insert_with_cms(agg, key, val, true);
    pthread_mutex_unlock(&agg->lock);
    return rv;
}

kv_pair_t array_aggregator_distinct_with_eviction(array_aggregator_t *agg,
    int key, int val)
{
    if (!agg || !agg->table) return (kv_pair_t){-1, 0};
    pthread_mutex_lock(&agg->lock);
    kv_pair_t rv;
    if (!agg->cms) rv = insert_no_cms_distinct(agg, key, val);
    else rv = insert_with_cms_distinct(agg, key, val);
    pthread_mutex_unlock(&agg->lock);
    return rv;
}

int array_aggregator_dump_and_delete(array_aggregator_t *agg,
    kv_pair_t *buf, size_t size)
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

int array_aggregator_is_empty(const array_aggregator_t *agg)
{
    if (!agg || !agg->table) return 1;
    pthread_mutex_lock((pthread_mutex_t *)&agg->lock);
    int empty = 1;
    for (int i = 0; i < agg->table_size; i++) {
        if (agg->table[i].occupied) { empty = 0; break; }
    }
    pthread_mutex_unlock((pthread_mutex_t *)&agg->lock);
    return empty;
}

void array_aggregator_lock(array_aggregator_t *agg)
{
    if (agg) pthread_mutex_lock(&agg->lock);
}

void array_aggregator_unlock(array_aggregator_t *agg)
{
    if (agg) pthread_mutex_unlock(&agg->lock);
}
