#ifndef HASHMAP_AGGREGATOR_H
#define HASHMAP_AGGREGATOR_H

#include <stddef.h>
#include <stdint.h>
#include <pthread.h>
#include "../kv_pair/kv_pair.h"

#ifdef __cplusplus
extern "C" {
#endif

/* Opaque aggregator instance. */
typedef struct hashmap_aggregator hashmap_aggregator_t;

/*
 * Create and initialize a hashmap aggregator.
 *
 * @param num_buckets      Number of hash buckets (controls collision rate).
 * @param max_entries      Maximum entries the hashmap can hold. 0 = unlimited.
 * @param reduce_fn        Function used for reduce: f(old_val, new_val) -> new_val.
 * @return Opaque handle on success, NULL on allocation failure.
 */
hashmap_aggregator_t *hashmap_aggregator_init(int num_buckets,
    int max_entries, int (*reduce_fn)(int, int));

/* Destroy the aggregator and free all memory. */
void hashmap_aggregator_destroy(hashmap_aggregator_t *agg);

/*
 * Return-value convention (all four operations below):
 *   {-1, 0}    — pair accepted: new key inserted, or existing key reduced
 *                in place.  rv.key == -1.  Nothing to forward.
 *   {key, val} — pair rejected: table full, key was new.  The returned pair
 *                is the original input.  rv.key >= 0.  Caller must forward.
 *
 * This matches array_aggregator_reduce, where rv.key >= 0 means an evicted
 * pair.  A single "if (rv.key >= 0) forward(rv)" branch works for all types.
 */

/*
 * Reduce: if key exists, apply reduce_fn in place and return {-1, 0}.
 * If key is new and table is not full, insert and return {-1, 0}.
 * If table is full (max_entries reached), reject and return {key, val}.
 */
kv_pair_t hashmap_aggregator_reduce(hashmap_aggregator_t *agg,
    int key, int val);

/*
 * Distinct: deduplicate exact (key, val) pairs.
 * If the same pair already exists, return {-1, 0}.
 * If the pair is new and the table is not full, insert and return {-1, 0}.
 * If the table is full, reject and return {key, val}.
 */
kv_pair_t hashmap_aggregator_distinct(hashmap_aggregator_t *agg,
    int key, int val);

/*
 * Reduce with eviction: no estimator, same behavior as reduce.
 * If table is full, reject and return {key, val}.
 */
kv_pair_t hashmap_aggregator_reduce_with_eviction(hashmap_aggregator_t *agg,
    int key, int val);

/*
 * Distinct with eviction: no estimator, same behavior as distinct.
 * If table is full, reject and return {key, val}.
 */
kv_pair_t hashmap_aggregator_distinct_with_eviction(hashmap_aggregator_t *agg,
    int key, int val);

/*
 * Dump all entries into buf (array of kv_pair_t).
 * @param size  Maximum number of kv_pair_t entries buf can hold.
 * @return      Number of entries actually dumped.
 * Entries are NOT removed from the table (unlike array_aggregator version).
 */
int hashmap_aggregator_dump(hashmap_aggregator_t *agg,
    kv_pair_t *buf, size_t size);

/*
 * Dump up to size entries into buf and remove them from the table.
 * @param size  Maximum number of kv_pair_t entries buf can hold.
 * @return      Number of entries dumped; 0 when the table is empty.
 * Mirrors array_aggregator_dump_and_delete for incremental draining.
 */
int hashmap_aggregator_dump_and_delete(hashmap_aggregator_t *agg,
    kv_pair_t *buf, size_t size);

/* Return 1 if the hashmap has no entries, 0 otherwise. */
int hashmap_aggregator_is_empty(const hashmap_aggregator_t *agg);

/* Return the current number of entries. */
int hashmap_aggregator_size(const hashmap_aggregator_t *agg);

/*
 * Acquire / release the internal lock protecting the entire aggregator.
 * All public data operations call these internally, but they are also
 * exposed so callers can perform a sequence of operations atomically.
 */
void hashmap_aggregator_lock(hashmap_aggregator_t *agg);
void hashmap_aggregator_unlock(hashmap_aggregator_t *agg);

#ifdef __cplusplus
}
#endif

#endif  /* HASHMAP_AGGREGATOR_H */
