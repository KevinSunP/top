#ifndef __MEMPOOL_H__
#define __MEMPOOL_H__

#include <stdlib.h>
#include <semaphore.h>

#define MEMPOOL_META_LEN sizeof(void *)

struct mempool_t {
    void *addr;
    size_t size;
    size_t ele_size;
    union {
        void *free_list;
        struct mempool_ele_t *remote_free_list;
    };
    sem_t lock;
};

struct mempool_ele_t {
    struct mempool_ele_t *next;
    void *addr;
};

/* Local mempool */

int mempool_create_by_size(struct mempool_t **mempool, void **addr, size_t size, size_t ele_size);

int mempool_create_by_addr(struct mempool_t **mempool, void *addr, size_t size, size_t ele_size);

void * mempool_alloc(struct mempool_t *mempool);

void mempool_free(struct mempool_t *mempool, void *addr);

void mempool_destroy(struct mempool_t **mempool);

void mempool_destroy_and_free(struct mempool_t **mempool);

/* Remote mempool */

int mempool_remote_create_by_addr(struct mempool_t **mempool, void *addr, size_t size, size_t ele_size);

void * mempool_remote_alloc(struct mempool_t *mempool);

void mempool_remote_free(struct mempool_t *mempool, void *addr);

void mempool_remote_destroy(struct mempool_t **mempool);

#endif  // __MEMPOOL_H__