#ifndef ARRAY_AGGREGATOR_H
#define ARRAY_AGGREGATOR_H

#include <stddef.h>
#include <stdint.h>
#include <pthread.h>
#include <kv_pair/kv_pair.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Opaque aggregator instance. */
typedef struct array_aggregator array_aggregator_t;
int array_aggregator_size(array_aggregator_t *agg);

/*
 * Create and initialize an aggregator instance.
 *
 * @param table_size       Number of hash table slots (prefer a prime).
 * @param cms_depth        CMS depth (rows); ignored when enable_estimator=0.
 * @param cms_width        CMS width (columns); ignored when enable_estimator=0.
 * @param aging_interval   Halve CMS counters every N inserts; ignored when enable_estimator=0.
 * @param reduce_fn        Function used for reduce: f(old_val, new_val) -> new_val.
 * @param enable_estimator 1 to enable Count-Min Sketch, 0 for plain FIFO eviction.
 * @param estimate_interval Update CMS every N key-value operations (sampling to reduce overhead).
 * @return Opaque handle on success, NULL on allocation failure.
 */
array_aggregator_t *array_aggregator_init(int table_size, int cms_depth,
    int cms_width, int aging_interval, int (*reduce_fn)(int, int),
    int enable_estimator, int estimate_interval);

/* Destroy the aggregator and free all memory. */
void array_aggregator_destroy(array_aggregator_t *agg);

/*
 * Reduce: aggregate val into the existing slot value via reduce_fn.
 * Without CMS: FIFO eviction on collision — unconditionally replace,
 *   returning the evicted pair.
 */
kv_pair_t array_aggregator_reduce(array_aggregator_t *agg,
    int key, int val);

/*
 * Distinct: deduplicate exact (key, val) pairs.
 * Pairs are hashed by both key and value, so different values for the same
 * key are treated as different records.
 * Without CMS: FIFO eviction on collision — unconditionally replace,
 *   returning the evicted pair.
 */
kv_pair_t array_aggregator_distinct(array_aggregator_t *agg,
    int key, int val);

/*
 * Reduce with CMS-based eviction.  On collision compare CMS frequency
 * estimates and evict the colder key.  When CMS is disabled, behaves
 * identically to array_aggregator_reduce.
 */
kv_pair_t array_aggregator_reduce_with_eviction(array_aggregator_t *agg,
    int key, int val);

/*
 * Distinct with CMS-based eviction.  CMS accounting also uses full pair
 * identity.  When CMS is disabled, behaves identically to
 * array_aggregator_distinct.
 */
kv_pair_t array_aggregator_distinct_with_eviction(array_aggregator_t *agg,
    int key, int val);

/*
 * Dump occupied slots into buf (array of kv_pair_t).
 * @param size  Maximum number of kv_pair_t entries buf can hold.
 * @return      Number of entries actually dumped.
 * Cleared slots are removed from the table.  If buf is too small,
 * partial results are returned and remaining entries stay in the table.
 */
int array_aggregator_dump_and_delete(array_aggregator_t *agg,
    kv_pair_t *buf, size_t size);

/* Return 1 if the table has no occupied slots, 0 otherwise. */
int array_aggregator_is_empty(const array_aggregator_t *agg);

/*
 * Acquire / release the internal lock protecting the entire aggregator.
 * All public data operations call these internally, but they are also
 * exposed so callers can perform a sequence of operations atomically.
 */
void array_aggregator_lock(array_aggregator_t *agg);
void array_aggregator_unlock(array_aggregator_t *agg);

#ifdef __cplusplus
}
#endif

#endif  /* ARRAY_AGGREGATOR_H */
