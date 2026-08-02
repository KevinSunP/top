#ifndef SORTER_ARRAY_H
#define SORTER_ARRAY_H

#include <stddef.h>

#include "../kv_pair/kv_pair.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct sorter_array sorter_array_t;

/*
 * sorter_array is a reducer-side 1-D array of sorters.
 * Each reducer slot owns one sorter and one internal lock.
 */
sorter_array_t *sorter_array_init(int nsorters);

/*
 * Submit base[0..n-1] into reducer slot col.
 * Returns 0 on success, -1 on allocation or parameter failure.
 */
int sorter_array_insert(sorter_array_t *arr, int col, const kv_pair_t *base, size_t n);

/*
 * Submit an already sorted base[0..n-1] into reducer slot col.
 * Returns 0 on success, -1 on allocation or parameter failure.
 */
int sorter_array_insert_sorted(sorter_array_t *arr, int col,
    const kv_pair_t *base, size_t n);

/* Merge the reducer slot's pending blocks into its intermediate result. */
void sorter_array_merge_intermediate(sorter_array_t *arr, int col);

/*
 * Final-merge one reducer slot and reset that slot to empty.
 * The caller owns the returned pointer and must free() it.
 * Returns NULL when the slot is empty or on failure.
 */
kv_pair_t *sorter_array_dump(sorter_array_t *arr, int col, size_t *out_count);

void sorter_array_destroy(sorter_array_t **arr_ptr);

#ifdef __cplusplus
}
#endif

#endif  // SORTER_ARRAY_H
