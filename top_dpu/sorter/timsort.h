#ifndef TIMSORT_H
#define TIMSORT_H

#include <stddef.h>
#include "../kv_pair/kv_pair.h"

typedef struct tim_sorter_t tim_sorter_t;

/* Sort one caller-owned block in place by key. */
int        sorter_sort_block(kv_pair_t *data, size_t count);

/* Allocate and initialise a new Sorter. Returns NULL on failure. */
tim_sorter_t    *sorter_create(void);

/* Free all memory owned by the Sorter. Safe to call with NULL. */
void       sorter_destroy(tim_sorter_t *s);

/*
 * Copy `count` kv_pair_t elements from `data` into the sorter as a new
 * pending block. The block is Timsorted in-place internally.
 * Returns 0 on success, -1 on allocation failure.
 */
int        sorter_submit(tim_sorter_t *s, const kv_pair_t *data, size_t count);

/*
 * Copy an already sorted block into the sorter as a pending block.
 * The caller remains responsible for the original data.
 */
int        sorter_submit_sorted(tim_sorter_t *s, const kv_pair_t *data, size_t count);

/*
 * Merge all pending blocks (and any prior intermediate result) into one
 * sorted array stored internally. Returns nothing — result stays private.
 */
void       sorter_merge_intermediate(tim_sorter_t *s);

/*
 * Merge all data into a single contiguous sorted array and return it.
 * The caller owns the returned pointer and must free() it.
 * The sorter is fully reset to its initial empty state after this call.
 * *out_count receives the number of elements. Returns NULL if empty or on error.
 */
kv_pair_t *sorter_merge_final(tim_sorter_t *s, size_t *out_count);

#endif /* TIMSORT_H */
