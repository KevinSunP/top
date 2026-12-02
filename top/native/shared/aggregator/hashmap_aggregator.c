#include <aggregator/hashmap_aggregator.h>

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
/* Hashmap with separate chaining                                            */
/* ========================================================================= */

typedef struct entry {
    int key;
    int val;
    struct entry *next;
} entry_t;

struct hashmap_aggregator {
    int num_buckets;
    int max_entries;     /* 0 = unlimited */
    int count;           /* current number of entries */
    int (*reduce_fn)(int, int);
    entry_t **buckets;
    pthread_mutex_t lock;
};

/* ========================================================================= */
/* Initialization / Destruction                                              */
/* ========================================================================= */

hashmap_aggregator_t *hashmap_aggregator_init(int num_buckets,
    int max_entries, int (*reduce_fn)(int, int))
{
    hashmap_aggregator_t *agg = (hashmap_aggregator_t *)malloc(sizeof(hashmap_aggregator_t));
    if (num_buckets <= 0) return NULL;
    if (!agg) return NULL;

    agg->buckets = (entry_t **)calloc((size_t)num_buckets, sizeof(entry_t *));
    if (!agg->buckets) {
        free(agg);
        return NULL;
    }
    agg->num_buckets = num_buckets;
    agg->max_entries = max_entries;
    agg->count = 0;
    agg->reduce_fn = reduce_fn;
    pthread_mutex_init(&agg->lock, NULL);
    return agg;
}

void hashmap_aggregator_destroy(hashmap_aggregator_t *agg)
{
    if (!agg) return;
    pthread_mutex_destroy(&agg->lock);
    for (int i = 0; i < agg->num_buckets; i++) {
        entry_t *e = agg->buckets[i];
        while (e) {
            entry_t *next = e->next;
            free(e);
            e = next;
        }
    }
    free(agg->buckets);
    free(agg);
}

/* ========================================================================= */
/* Internal helpers                                                          */
/* ========================================================================= */

static inline int hash_bucket(const hashmap_aggregator_t *agg, int key)
{
    return (int)(xxhash32((uint32_t)key, 0) % (uint32_t)agg->num_buckets);
}

static inline int hash_bucket_pair(const hashmap_aggregator_t *agg, int key, int val)
{
    return (int)(pair_hash32(key, val) % (uint32_t)agg->num_buckets);
}

/*
 * Find entry by key.  Returns pointer to the entry if found, NULL otherwise.
 */
static entry_t *find_entry(const hashmap_aggregator_t *agg, int key)
{
    int idx = hash_bucket(agg, key);
    for (entry_t *e = agg->buckets[idx]; e; e = e->next) {
        if (e->key == key) return e;
    }
    return NULL;
}

static entry_t *find_exact_entry(const hashmap_aggregator_t *agg, int key, int val)
{
    int idx = hash_bucket_pair(agg, key, val);
    for (entry_t *e = agg->buckets[idx]; e; e = e->next) {
        if (e->key == key && e->val == val) return e;
    }
    return NULL;
}

/* Return value for every successful operation (new insert or in-place update). */
static kv_pair_t kv_accepted(void)
{
    kv_pair_t r = {-1, 0};
    return r;
}

/*
 * Try to insert a new entry.
 * Returns {-1, 0} on success.
 * Returns {key, val} (the input pair) when the table is full — the caller
 * must forward this rejected pair downstream.
 */
static kv_pair_t insert_new(hashmap_aggregator_t *agg, int key, int val)
{
    if (agg->max_entries > 0 && agg->count >= agg->max_entries) {
        kv_pair_t rejected = {key, val};
        return rejected;
    }

    entry_t *e = (entry_t *)malloc(sizeof(entry_t));
    if (!e) {
        kv_pair_t rejected = {key, val};
        return rejected;
    }

    e->key = key;
    e->val = val;
    int idx = hash_bucket(agg, key);
    e->next = agg->buckets[idx];
    agg->buckets[idx] = e;
    agg->count++;
    return kv_accepted();
}

static kv_pair_t insert_new_pair(hashmap_aggregator_t *agg, int key, int val)
{
    if (agg->max_entries > 0 && agg->count >= agg->max_entries) {
        kv_pair_t rejected = {key, val};
        return rejected;
    }

    entry_t *e = (entry_t *)malloc(sizeof(entry_t));
    if (!e) {
        kv_pair_t rejected = {key, val};
        return rejected;
    }

    e->key = key;
    e->val = val;
    int idx = hash_bucket_pair(agg, key, val);
    e->next = agg->buckets[idx];
    agg->buckets[idx] = e;
    agg->count++;
    return kv_accepted();
}

/*
 * Update an existing entry in place.  Always returns {-1, 0} — the update
 * is applied internally; the caller does not need to forward anything.
 */
static kv_pair_t replace_entry(hashmap_aggregator_t *agg,
    int key, int val, int do_reduce)
{
    entry_t *e = find_entry(agg, key);

    if (do_reduce && agg->reduce_fn)
        e->val = agg->reduce_fn(e->val, val);
    else
        e->val = val;
    (void)key;
    return kv_accepted();
}

/* ========================================================================= */
/* Public API                                                                */
/* ========================================================================= */

kv_pair_t hashmap_aggregator_reduce(hashmap_aggregator_t *agg,
    int key, int val)
{
    if (!agg || !agg->buckets) return kv_accepted();
    pthread_mutex_lock(&agg->lock);
    entry_t *e = find_entry(agg, key);
    kv_pair_t rv;
    if (e) rv = replace_entry(agg, key, val, true);
    else   rv = insert_new(agg, key, val);
    pthread_mutex_unlock(&agg->lock);
    return rv;
}

kv_pair_t hashmap_aggregator_distinct(hashmap_aggregator_t *agg,
    int key, int val)
{
    if (!agg || !agg->buckets) return kv_accepted();
    pthread_mutex_lock(&agg->lock);
    entry_t *e = find_exact_entry(agg, key, val);
    kv_pair_t rv;
    if (e) rv = kv_accepted();
    else   rv = insert_new_pair(agg, key, val);
    pthread_mutex_unlock(&agg->lock);
    return rv;
}

kv_pair_t hashmap_aggregator_reduce_with_eviction(hashmap_aggregator_t *agg,
    int key, int val)
{
    return hashmap_aggregator_reduce(agg, key, val);
}

kv_pair_t hashmap_aggregator_distinct_with_eviction(hashmap_aggregator_t *agg,
    int key, int val)
{
    return hashmap_aggregator_distinct(agg, key, val);
}

int hashmap_aggregator_dump(hashmap_aggregator_t *agg,
    kv_pair_t *buf, size_t size)
{
    if (!agg || !agg->buckets || !buf || size == 0) return 0;
    pthread_mutex_lock(&agg->lock);
    int dumped = 0;
    for (int i = 0; i < agg->num_buckets && (size_t)dumped < size; i++) {
        for (entry_t *e = agg->buckets[i]; e && (size_t)dumped < size; e = e->next) {
            buf[dumped].key = e->key;
            buf[dumped].val = e->val;
            dumped++;
        }
    }
    pthread_mutex_unlock(&agg->lock);
    return dumped;
}

int hashmap_aggregator_dump_and_delete(hashmap_aggregator_t *agg,
    kv_pair_t *buf, size_t size)
{
    if (!agg || !agg->buckets || !buf || size == 0) return 0;
    pthread_mutex_lock(&agg->lock);
    int dumped = 0;
    for (int i = 0; i < agg->num_buckets && (size_t)dumped < size; i++) {
        entry_t **p = &agg->buckets[i];
        while (*p && (size_t)dumped < size) {
            entry_t *e = *p;
            buf[dumped].key = e->key;
            buf[dumped].val = e->val;
            dumped++;
            *p = e->next;
            free(e);
            agg->count--;
        }
    }
    pthread_mutex_unlock(&agg->lock);
    return dumped;
}

int hashmap_aggregator_is_empty(const hashmap_aggregator_t *agg)
{
    if (!agg) return 1;
    pthread_mutex_lock((pthread_mutex_t *)&agg->lock);
    int empty = (agg->count == 0);
    pthread_mutex_unlock((pthread_mutex_t *)&agg->lock);
    return empty;
}

int hashmap_aggregator_size(const hashmap_aggregator_t *agg)
{
    if (!agg) return 0;
    pthread_mutex_lock((pthread_mutex_t *)&agg->lock);
    int size = agg->count;
    pthread_mutex_unlock((pthread_mutex_t *)&agg->lock);
    return size;
}

void hashmap_aggregator_lock(hashmap_aggregator_t *agg)
{
    if (agg) pthread_mutex_lock(&agg->lock);
}

void hashmap_aggregator_unlock(hashmap_aggregator_t *agg)
{
    if (agg) pthread_mutex_unlock(&agg->lock);
}
