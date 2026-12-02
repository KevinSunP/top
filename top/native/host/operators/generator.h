#ifndef TOP_QUERY_GENERATOR_H
#define TOP_QUERY_GENERATOR_H
#include <operators/query.h>
static inline uint32_t top_query_mix(uint32_t x)
{
    x ^= x >> 16; x *= UINT32_C(0x7feb352d); x ^= x >> 15;
    x *= UINT32_C(0x846ca68b); return x ^ (x >> 16);
}
static inline kv_pair_t top_query_generate(int mode, uint32_t id, uint32_t seed, int keys)
{
    uint32_t a = top_query_mix(id ^ seed), b = top_query_mix(id ^ seed ^ UINT32_C(0x9e3779b9));
    if(mode == TOP_QUERY_TOPK) return (kv_pair_t){(int)id, (int32_t)b};
    int x = (int)(a % (uint32_t)keys) - keys / 2;
    int y = (int)(b % (uint32_t)keys) - keys / 2;
    return (kv_pair_t){x, mode == TOP_QUERY_SKYLINE ? y : (int32_t)b};
}
#endif
