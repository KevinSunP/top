#ifndef KV_STREAM_H
#define KV_STREAM_H
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <kv_pair/kv_pair.h>

/* Bounded-state IID generator. A zero exponent selects uniform keys. */
typedef struct {
    double *probability;
    uint32_t *alias;
    uint64_t state;
    unsigned keys;
    bool cyclic;
    unsigned order_mode;
    uint64_t cursor;
    unsigned *counts;
    void *ordered;
    size_t ordered_capacity;
} kv_stream_t;
int kv_stream_init(kv_stream_t *stream, unsigned keys, double zipf, uint64_t seed, unsigned lane);
int kv_stream_configure_order(kv_stream_t *stream, bool cyclic, unsigned order_mode);
void kv_stream_generate(kv_stream_t *stream, kv_pair_t *data, size_t count, bool fixed_value);
void kv_stream_destroy(kv_stream_t *stream);
#endif
