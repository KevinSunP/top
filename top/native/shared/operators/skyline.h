#ifndef TOP_SKYLINE_H
#define TOP_SKYLINE_H
#include <stddef.h>
#include <stdio.h>
#include <kv_pair/kv_pair.h>
int top_point_compare(const void *, const void *);
/* Compact a block, forwarding every nondominated cache eviction. */
int top_skyline_prune(kv_pair_t *, size_t count, size_t budget, size_t *survivors);
/* Bounded runs and pairwise external merges; output is ordered by x then y. */
typedef struct top_skyline_sort {
    kv_pair_t *buffer;
    size_t count, capacity;
    FILE *runs[64];
} top_skyline_sort_t;
int top_skyline_init(top_skyline_sort_t *, size_t run_pairs);
int top_skyline_insert(top_skyline_sort_t *, const kv_pair_t *, size_t);
int top_skyline_finish(top_skyline_sort_t *, FILE **output, size_t *count);
void top_skyline_destroy(top_skyline_sort_t *);
#endif
