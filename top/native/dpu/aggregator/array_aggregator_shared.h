#ifndef ARRAY_AGGREGATOR_SHARED_H
#define ARRAY_AGGREGATOR_SHARED_H

#include <stddef.h>
#include <stdint.h>
#include <pthread.h>

#include <kv_pair/kv_pair.h>
#include <aggregator/atomic_cms.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * array_aggregator_shared — array aggregator that borrows a shared atomic CMS.
 *
 * Unlike array_aggregator, this variant does NOT own a CMS.  One atomic_cms_t
 * can be passed to many aggregator instances running on separate threads.
 * The aggregator itself is still protected by a per-instance mutex (it is not
 * lock-free), but CMS reads and writes are fully thread-safe without holding
 * that mutex.
 *
 * Aging is managed entirely inside atomic_cms_t, driven by the cumulative
 * count of actual atomic_cms_increment calls across all aggregators.  The
 * aging_interval parameter of the CMS should therefore be scaled to the
 * combined insert rate of all aggregators that share it.
 *
 * Passing cms = NULL disables frequency-based eviction; collisions use plain
 * FIFO eviction (identical behaviour to array_aggregator with no CMS).
 */

typedef struct array_aggregator_shared array_aggregator_shared_t;
int array_aggregator_shared_size(array_aggregator_shared_t *agg);

/*
 * Create and initialise a shared aggregator.
 *
 * @param table_size        Number of hash table slots (prefer a prime).
 * @param reduce_fn         Reduction function: f(old_val, new_val) -> new_val.
 * @param cms               Shared atomic CMS, or NULL for FIFO-only eviction.
 * @param estimate_interval Update the CMS every N key-value operations
 *                          (per-instance sampling to reduce overhead).
 *                          Ignored when cms == NULL.  Must be >= 1.
 * @return  Opaque handle on success, NULL on allocation failure.
 */
array_aggregator_shared_t *array_aggregator_shared_init(
    int table_size,
    int (*reduce_fn)(int, int),
    atomic_cms_t *cms,
    int estimate_interval);

/* Destroy the aggregator and free its table.  Does NOT free the shared CMS. */
void array_aggregator_shared_destroy(array_aggregator_shared_t *agg);

/*
 * Reduce: aggregate val into the existing slot value via reduce_fn.
 * Without CMS: FIFO eviction on collision.
 */
kv_pair_t array_aggregator_shared_reduce(
    array_aggregator_shared_t *agg, int key, int val);

/*
 * Distinct: deduplicate exact (key, val) pairs.
 * Pairs are hashed by both key and value, so different values for the same
 * key are treated as different records.
 * Without CMS: FIFO eviction on collision.
 */
kv_pair_t array_aggregator_shared_distinct(
    array_aggregator_shared_t *agg, int key, int val);

/*
 * Reduce with CMS-based eviction.  On collision compare CMS frequency
 * estimates; evict the colder key.  Falls back to FIFO if cms == NULL.
 */
kv_pair_t array_aggregator_shared_reduce_with_eviction(
    array_aggregator_shared_t *agg, int key, int val);

/*
 * Distinct with CMS-based eviction.  CMS accounting also uses full pair
 * identity.  Falls back to FIFO if cms == NULL.
 */
kv_pair_t array_aggregator_shared_distinct_with_eviction(
    array_aggregator_shared_t *agg, int key, int val);

/*
 * Dump occupied slots into buf and clear them from the table.
 * @return  Number of entries dumped (at most size).
 */
int array_aggregator_shared_dump_and_delete(
    array_aggregator_shared_t *agg, kv_pair_t *buf, size_t size);

/* Return 1 if the table has no occupied slots, 0 otherwise. */
int array_aggregator_shared_is_empty(array_aggregator_shared_t *agg);

/*
 * Expose the per-instance lock so callers can perform a sequence of
 * operations atomically (e.g. check-then-dump).
 */
void array_aggregator_shared_lock(array_aggregator_shared_t *agg);
void array_aggregator_shared_unlock(array_aggregator_shared_t *agg);

#ifdef __cplusplus
}
#endif

#endif /* ARRAY_AGGREGATOR_SHARED_H */
