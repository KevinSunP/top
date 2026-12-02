#ifndef TOP_SPARK_PARTITION_H
#define TOP_SPARK_PARTITION_H
#include <stdint.h>

static inline uint32_t spark_rotl(uint32_t x, int n)
{ return (x << n) | (x >> (32 - n)); }

static inline uint32_t spark_mix(uint32_t h, uint32_t k)
{
    k *= UINT32_C(0xcc9e2d51);
    k = spark_rotl(k, 15) * UINT32_C(0x1b873593);
    return spark_rotl(h ^ k, 13) * 5 + UINT32_C(0xe6546b64);
}

static inline int32_t spark_tuple_hash(int key, int value)
{
    uint32_t h = spark_mix(spark_mix(UINT32_C(0xcafebabe), (uint32_t)key),
        (uint32_t)value) ^ 2;
    h ^= h >> 16; h *= UINT32_C(0x85ebca6b);
    h ^= h >> 13; h *= UINT32_C(0xc2b2ae35);
    h ^= h >> 16;
    return (int32_t)h;
}

/* Spark RangePartitioner assigns equality to the lower range. */
static inline int spark_partition(int key, int value, int reducers, int distinct,
    const int *bounds, int n)
{
    if(n >= 0) {
        int low = 0, high = n;
        while(low < high) {
            int mid = low + (high - low) / 2;
            if(key > bounds[mid]) low = mid + 1; else high = mid;
        }
        return low;
    }
    int hash = distinct ? spark_tuple_hash(key, value) : key;
    int r = hash % reducers;
    return r < 0 ? r + reducers : r;
}
#endif
