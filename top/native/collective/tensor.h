#ifndef TOP_TENSOR_H
#define TOP_TENSOR_H
#include <stddef.h>
#include <stdint.h>
#define TOP_COLLECTIVE_MAX_RANKS 64
#define TOP_TENSOR_I64 1
#define TOP_TENSOR_F32 2
typedef struct top_tensor_desc {
    uint64_t operation, epoch, elements, integer_bound;
    uint32_t ranks, contributors, chunk_elements, dtype, slots, alpha_units, allreduce, passive;
} top_tensor_desc_t;
size_t top_tensor_width(uint32_t dtype);
uint64_t top_tensor_chunks(const top_tensor_desc_t *);
size_t top_tensor_length(const top_tensor_desc_t *, uint64_t chunk);
int top_tensor_validate(const top_tensor_desc_t *);
int top_tensor_values(const top_tensor_desc_t *, const void *, size_t count);
int top_tensor_add(const top_tensor_desc_t *, void *sum, const void *values, size_t count);
/* Return zero only after taking ownership of the complete delta. A failed send
 * leaves its resident slot intact; the operation must abort before further input. */
typedef int (*top_tensor_emit_fn)(void *, uint64_t chunk, uint32_t weight, const void *, size_t count);
typedef struct top_tensor_slot { uint64_t chunk; uint32_t weight; void *values; } top_tensor_slot_t;
typedef struct top_tensor_source {
    top_tensor_desc_t desc;
    top_tensor_slot_t *slots;
    uint64_t *next_chunk;
    unsigned char *finished;
    uint32_t completed, cursor;
    int closed, failed;
    uint64_t selected, supplemental, bypassed, emitted, flushes;
    top_tensor_emit_fn emit;
    void *context;
} top_tensor_source_t;
int top_tensor_source_init(top_tensor_source_t *, const top_tensor_desc_t *, top_tensor_emit_fn, void *);
int top_tensor_source_push(top_tensor_source_t *, uint32_t mapper, uint64_t chunk, const void *, size_t count);
int top_tensor_source_finish(top_tensor_source_t *, uint32_t mapper);
void top_tensor_source_destroy(top_tensor_source_t *);
#endif
