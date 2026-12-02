#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <stdatomic.h>
#include <stddef.h>

#include <mempool/mempool.h>

#define MEMPOOL_WORD_BITS 64ULL

static int mempool_addr_valid(mempool_t *mempool, void *addr)
{
    ptrdiff_t delta;

    if(mempool == NULL || addr == NULL) {
        return 0;
    }

    delta = (char *)addr - (char *)mempool->addr;
    if(delta < 0 || (size_t)delta >= mempool->capacity * mempool->ele_size) {
        return 0;
    }

    return ((size_t)delta % mempool->ele_size) == 0;
}

static inline size_t mempool_addr_to_index(mempool_t *mempool, void *addr)
{
    return (size_t)(((char *)addr - (char *)mempool->addr) / mempool->ele_size);
}

static inline void *mempool_index_to_addr(mempool_t *mempool, size_t idx)
{
    return (void *)((char *)mempool->addr + idx * mempool->ele_size);
}

static inline int mempool_claim_bit(mempool_t *mempool, size_t idx)
{
    size_t word_idx = idx / MEMPOOL_WORD_BITS;
    size_t bit_idx = idx % MEMPOOL_WORD_BITS;
    unsigned long long mask = 1ULL << bit_idx;
    unsigned long long word;
    unsigned long long desired;

    word = atomic_load_explicit(&mempool->bitmap[word_idx], memory_order_acquire);
    while((word & mask) != 0ULL) {
        desired = word & ~mask;
        if(atomic_compare_exchange_weak_explicit(&mempool->bitmap[word_idx],
                                                 &word,
                                                 desired,
                                                 memory_order_acq_rel,
                                                 memory_order_acquire)) {
            return 1;
        }
    }

    return 0;
}

static inline void *mempool_alloc_common(mempool_t *mempool)
{
    size_t start;

    if(mempool == NULL) {
        return NULL;
    }

    start = atomic_fetch_add_explicit(&mempool->rover, 1, memory_order_relaxed);
    for(size_t pass = 0; pass < mempool->bitmap_words; ++pass) {
        size_t word_idx = (start + pass) % mempool->bitmap_words;
        unsigned long long word = atomic_load_explicit(&mempool->bitmap[word_idx], memory_order_acquire);

        while(word != 0ULL) {
            size_t bit_idx = (size_t)__builtin_ctzll(word);
            size_t idx = word_idx * MEMPOOL_WORD_BITS + bit_idx;

            if(idx >= mempool->capacity) {
                break;
            }

            if(mempool_claim_bit(mempool, idx)) {
                return mempool_index_to_addr(mempool, idx);
            }

            word = atomic_load_explicit(&mempool->bitmap[word_idx], memory_order_acquire);
        }
    }

    return NULL;
}

static inline int mempool_free_common(mempool_t *mempool, void *addr)
{
    size_t idx;
    size_t word_idx;
    size_t bit_idx;
    unsigned long long mask;
    unsigned long long old;

    if(!mempool_addr_valid(mempool, addr)) {
        return -1;
    }

    idx = mempool_addr_to_index(mempool, addr);
    word_idx = idx / MEMPOOL_WORD_BITS;
    bit_idx = idx % MEMPOOL_WORD_BITS;
    mask = 1ULL << bit_idx;

    old = atomic_fetch_or_explicit(&mempool->bitmap[word_idx], mask, memory_order_acq_rel);
    if((old & mask) != 0ULL) {
        return -2;
    }

    return 0;
}

static mempool_t *mempool_create_common(void *addr, size_t size, size_t ele_size)
{
    mempool_t *mempool;
    size_t capacity;
    size_t bitmap_words;

    if(addr == NULL || ele_size == 0 || size < ele_size) {
        return NULL;
    }

    capacity = size / ele_size;
    if(capacity == 0) {
        return NULL;
    }

    bitmap_words = (capacity + MEMPOOL_WORD_BITS - 1) / MEMPOOL_WORD_BITS;

    mempool = malloc(sizeof(*mempool));
    if(mempool == NULL) {
        return NULL;
    }

    mempool->bitmap = calloc(bitmap_words, sizeof(*mempool->bitmap));
    if(mempool->bitmap == NULL) {
        free(mempool);
        return NULL;
    }

    mempool->addr = addr;
    mempool->size = size;
    mempool->ele_size = ele_size;
    mempool->capacity = capacity;
    mempool->bitmap_words = bitmap_words;
    atomic_init(&mempool->rover, 0);

    for(size_t w = 0; w < bitmap_words; ++w) {
        unsigned long long bits = ~0ULL;

        if(w == bitmap_words - 1) {
            size_t used_bits = capacity - (w * MEMPOOL_WORD_BITS);
            if(used_bits < MEMPOOL_WORD_BITS) {
                bits = (used_bits == 64) ? ~0ULL : ((1ULL << used_bits) - 1ULL);
            }
        }

        atomic_init(&mempool->bitmap[w], bits);
    }

    return mempool;
}

mempool_t *
mempool_create_by_size(void **addr, size_t size, size_t ele_size)
{
    mempool_t *mempool;

    if(addr == NULL || ele_size < MEMPOOL_META_LEN || size < ele_size) {
        fprintf(stderr, "[ERROR]mempool.c: invalid size\n");
        return NULL;
    }

    *addr = malloc(size);
    if(*addr == NULL) {
        fprintf(stderr, "[ERROR]mempool.c: malloc failed\n");
        return NULL;
    }

    mempool = mempool_create_common(*addr, size, ele_size);
    if(mempool == NULL) {
        free(*addr);
        *addr = NULL;
    }

    return mempool;
}

mempool_t *
mempool_create_by_addr(void *addr, size_t size, size_t ele_size)
{
    if(ele_size < MEMPOOL_META_LEN) {
        return NULL;
    }

    return mempool_create_common(addr, size, ele_size);
}

void *
mempool_alloc(mempool_t *mempool)
{
    return mempool_alloc_common(mempool);
}

void
mempool_free(mempool_t *mempool, void *addr)
{
    int rc = mempool_free_common(mempool, addr);

    if(rc == -1) {
        fprintf(stderr, "[ERROR]mempool.c: free invalid\n");
    } else if(rc == -2) {
        fprintf(stderr, "[ERROR]mempool.c: free overflow\n");
    }
}

void
mempool_destroy(mempool_t *mempool)
{
    if(mempool == NULL) {
        return;
    }

    free(mempool->bitmap);
    free(mempool);
}

void
mempool_destroy_and_free(mempool_t *mempool)
{
    if(mempool == NULL) {
        return;
    }

    free(mempool->addr);
    free(mempool->bitmap);
    free(mempool);
}

mempool_t *
mempool_remote_create_by_addr(void *addr, size_t size, size_t ele_size)
{
    return mempool_create_common(addr, size, ele_size);
}

void *
mempool_remote_alloc(mempool_t *mempool)
{
    return mempool_alloc_common(mempool);
}

void
mempool_remote_free(mempool_t *mempool, void *addr)
{
    int rc = mempool_free_common(mempool, addr);

    if(rc == -1) {
        fprintf(stderr, "[ERROR]mempool.c: remote free invalid\n");
    } else if(rc == -2) {
        fprintf(stderr, "[ERROR]mempool.c: remote free overflow\n");
    }
}

void
mempool_remote_destroy(mempool_t *mempool)
{
    mempool_destroy(mempool);
}
