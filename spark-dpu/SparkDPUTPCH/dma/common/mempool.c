#include <stdio.h>
#include <string.h>
#include <memory.h>

#include "mempool.h"

int
mempool_create_by_size(struct mempool_t **mempool, void **addr, size_t size, size_t ele_size)
{
    int ret;

    if(ele_size < MEMPOOL_META_LEN || size < ele_size) {
        fprintf(stderr, "[ERROR]mempool.c: invalid size\n");
        return -1;
    }

    *addr = malloc(size);
    if(*addr == NULL) {
        fprintf(stderr, "[ERROR]mempool.c: malloc failed\n");
        return -1;
    }

    if(mempool_create_by_addr(mempool, *addr, size, ele_size) < 0) {
        free(*addr);
        return -1;
    }

    return 0;
}

int
mempool_create_by_addr(struct mempool_t **mempool, void *addr, size_t size, size_t ele_size)
{
    size_t i;
    void *p, *end;

    if(ele_size < MEMPOOL_META_LEN || size < ele_size) {
        return -1;
    }

    *mempool = malloc(sizeof(struct mempool_t));
    (*mempool)->addr = addr;
    (*mempool)->size = size;
    (*mempool)->ele_size = ele_size;
    (*mempool)->free_list = addr;

    sem_init(&((*mempool)->lock), 0, 1);

    p = addr;
    end = p + size - 2 * ele_size;
    while(p <= end) {
        *((void **)p) = p + ele_size;
        p += ele_size;
    }
    *((void **)p) = NULL;

    return 0;
}

inline void *
mempool_alloc(struct mempool_t *mempool)
{
    void *ret, *new;

    sem_wait(&(mempool->lock));
    ret = mempool->free_list;
    if(__glibc_unlikely(ret == NULL)) {
        sem_post(&(mempool->lock));
        return NULL;
    }

    mempool->free_list = *((void**)ret);
    sem_post(&(mempool->lock));

    return ret;
}

inline void
mempool_free(struct mempool_t *mempool, void *addr)
{   
    if(__glibc_unlikely((addr - mempool->addr) % mempool->ele_size != 0)) {
        fprintf(stderr, "[ERROR]mempool.c: free invalid\n");
    }

    sem_wait(&(mempool->lock));
    *((void**)addr) = mempool->free_list;
    mempool->free_list = addr;
    sem_post(&(mempool->lock));
}

void
mempool_destroy(struct mempool_t **mempool)
{
    sem_destroy(&((*mempool)->lock));
    free(*mempool);
    *mempool = NULL;
}

void
mempool_destroy_and_free(struct mempool_t **mempool)
{
    free((*mempool)->addr);
    sem_destroy(&((*mempool)->lock));
    free(*mempool);
    *mempool = NULL;
}

int
mempool_remote_create_by_addr(struct mempool_t **mempool, void *addr, size_t size, size_t ele_size)
{
    size_t i;
    void *p, *end;
    struct mempool_ele_t *tail;

    if(ele_size == 0 || size < ele_size) {
        return -1;
    }

    *mempool = malloc(sizeof(struct mempool_t));
    (*mempool)->addr = addr;
    (*mempool)->size = size;
    (*mempool)->ele_size = ele_size;
    (*mempool)->free_list = malloc(sizeof(struct mempool_ele_t));
    memset((*mempool)->free_list, 0, sizeof(struct mempool_ele_t));

    sem_init(&((*mempool)->lock), 0, 1);

    p = addr;
    end = p + size - ele_size;
    tail = (*mempool)->free_list;
    while(p <= end) {
        tail->next = malloc(sizeof(struct mempool_ele_t));
        tail = tail->next;
        tail->addr = p;
        tail->next = NULL;
        p += ele_size;
    }

    return 0;
}

inline void *
mempool_remote_alloc(struct mempool_t *mempool)
{
    void *ret;
    struct mempool_ele_t *ele;
    struct mempool_ele_t *free_list = mempool->remote_free_list;

    sem_wait(&(mempool->lock));
    ele = free_list->next;
    if(__glibc_unlikely(ele == NULL)) {
        sem_post(&(mempool->lock));
        return NULL;
    }

    free_list->next = ele->next;
    sem_post(&(mempool->lock));

    ret = ele->addr;
    free(ele);
    return ret;
}

inline void
mempool_remote_free(struct mempool_t *mempool, void *addr)
{
    void *ret;
    struct mempool_ele_t *ele, *next_ele;
    struct mempool_ele_t *free_list = mempool->remote_free_list;

    ele = malloc(sizeof(struct mempool_ele_t));
    ele->addr = addr;

    sem_wait(&(mempool->lock));
    ele->next = free_list->next;
    free_list->next = ele;
    sem_post(&(mempool)->lock);
}

void
mempool_remote_destroy(struct mempool_t **mempool)
{
    struct mempool_ele_t *ele = (*mempool)->remote_free_list;
    struct mempool_ele_t *tmp;

    while(ele) {
        tmp = ele->next;
        free(ele);
        ele = tmp;
    }

    free(*mempool);
    *mempool = NULL;
}