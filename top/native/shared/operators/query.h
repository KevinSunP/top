#ifndef TOP_QUERY_H
#define TOP_QUERY_H
#include <operators/membership.h>
#include <operators/skyline.h>
#include <operators/topk.h>
/* Values extend the existing TOP mode numbering. */
#define TOP_QUERY_TOPK 5
#define TOP_QUERY_SKYLINE 6
#define TOP_QUERY_SEMIJOIN 7
typedef struct top_query_config {
    uint64_t k;
    uint64_t partial_pairs;
    uint64_t run_pairs;
    uint64_t build_budget_bytes;
    uint64_t bloom_bytes;
    unsigned bloom_hashes;
    int receiver_compute;
    const char *build_path;
    const char *build_digest;
} top_query_config_t;
static inline int top_query_mode(int mode) { return mode>=TOP_QUERY_TOPK && mode<=TOP_QUERY_SEMIJOIN; }
/* Block-scoped partials flush all owned candidates before return. R precedes
 * untouched B; output fits in count pairs. No ownership survives a call. */
int top_query_prefix(int mode,const top_query_config_t *,const top_membership_t *,
    kv_pair_t *,size_t count,size_t selected,size_t *remaining);
/* Witnesses contain already emitted candidates and own no pending output.
 * Use an independent state for each reducer, worker, and processing stage. */
int top_query_prefix_tracked(int mode,const top_query_config_t *,const top_membership_t *,
    top_topk_t *witnesses,kv_pair_t *,size_t count,size_t selected,size_t *remaining);
#endif
