#ifndef MEMPOOL_H
#define MEMPOOL_H

#include <stdlib.h>
#include <stdatomic.h>

#define MEMPOOL_META_LEN sizeof(void *)

struct mempool {
    void *addr;
    size_t size;
    size_t ele_size;
    size_t capacity;
    size_t bitmap_words;
    _Atomic(size_t) rover;
    _Atomic(unsigned long long) *bitmap;
};

typedef struct mempool mempool_t;

/*
 * Local mempool
 *
 * The pool tracks fixed-size elements inside one caller-provided contiguous
 * region, or inside a region allocated by mempool_create_by_size().
 *
 * Ownership:
 *   - create_by_addr() / remote_create_by_addr(): caller owns backing memory.
 *   - create_by_size(): pool owns the allocated backing memory and must be
 *     released with mempool_destroy_and_free().
 */

mempool_t *mempool_create_by_size(void **addr, size_t size, size_t ele_size);

mempool_t *mempool_create_by_addr(void *addr, size_t size, size_t ele_size);

void * mempool_alloc(mempool_t *mempool);

void mempool_free(mempool_t *mempool, void *addr);

void mempool_destroy(mempool_t *mempool);

/* Use only for pools created by mempool_create_by_size(). */
void mempool_destroy_and_free(mempool_t *mempool);

/*
 * Remote mempool
 *
 * The remote variants share the same bitmap allocator semantics; the naming
 * only reflects the intended ownership of the underlying address range in the
 * rest of top_dpu.
 */

mempool_t *mempool_remote_create_by_addr(void *addr, size_t size, size_t ele_size);

void * mempool_remote_alloc(mempool_t *mempool);

void mempool_remote_free(mempool_t *mempool, void *addr);

void mempool_remote_destroy(mempool_t *mempool);

#endif  // MEMPOOL_H
