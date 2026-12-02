#ifndef TOP_TOPK_H
#define TOP_TOPK_H
#include <stddef.h>
#include <kv_pair/kv_pair.h>
typedef struct top_topk { kv_pair_t *heap; size_t count, k; } top_topk_t;
/* Descending score, ascending stable record id. */
int top_topk_compare(const void *, const void *);
int top_topk_init(top_topk_t *, size_t k);
void top_topk_destroy(top_topk_t *);
void top_topk_insert(top_topk_t *, kv_pair_t);
/* Admit a candidate that improves the retained top-k, preserving occurrences. */
int top_topk_offer(top_topk_t *, kv_pair_t);
void top_topk_array_destroy(top_topk_t **, size_t count);
size_t top_topk_finish(top_topk_t *, kv_pair_t *output);
#endif
