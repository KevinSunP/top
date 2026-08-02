#ifndef KV_GENERATOR_H
#define KV_GENERATOR_H

#include "../kv_pair/kv_pair.h"

/* Define rank-value pair structure */
struct rv_pair {
    int rank;
    int val;
};

typedef struct rv_pair rv_pair_t;

int* generate_key_pool(int distinct_keys);

int generate_uniform_kv_pairs(kv_pair_t* pairs, int pair_count, int distinct_keys, int* key_pool, int mode);

int generate_zipf_kv_pairs(kv_pair_t* pairs, int pair_count, int distinct_keys, double skew, int order_mode, int* key_pool);

int generate_zipf_rv_pairs(rv_pair_t* rv_pairs, int pair_count, int distinct_keys, double skew);

void reorder_rv_pairs_by_frequency(rv_pair_t* rv_pairs, int pair_count, int distinct_keys, int order_mode);

void map_rv_pairs_to_kv_pairs(rv_pair_t* rv_pairs, int pair_count, int* key_pool);

#endif  // KV_GENERATOR_H