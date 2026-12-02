#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <spill_forward/spill_forward.h>
#include <kv_pair/kv_pair.h>

static int spill_forward_index_valid(spill_forward_t *spill_forward, int mid, int rid)
{
    if(spill_forward == NULL) {
        return 0;
    }

    if(mid < 0 || mid >= spill_forward->num_mapper) {
        return 0;
    }

    if(rid < 0 || rid >= spill_forward->num_reducer) {
        return 0;
    }

    return 1;
}

static size_t spill_forward_index(spill_forward_t *spill_forward, int mid, int rid)
{
    return (size_t)mid * (size_t)spill_forward->num_reducer + (size_t)rid;
}

static pthread_mutex_t *spill_forward_lock(spill_forward_t *spill_forward, int mid, int rid)
{
    return &(spill_forward->locks[spill_forward_index(spill_forward, mid, rid)]);
}

static block_counter_send_t *spill_forward_counter(spill_forward_t *spill_forward, int mid, int rid)
{
    return &(spill_forward->block_counters[spill_forward_index(spill_forward, mid, rid)]);
}

static spill_forward_block_t *spill_forward_block_create(spill_forward_t *spill_forward, int mid, int rid)
{
    spill_forward_block_t *block;

    block = malloc(spill_forward->block_size);
    if(block == NULL) {
        return NULL;
    }

    block->meta.sid = spill_forward->sid;
    block->meta.mid = mid;
    block->meta.rid = rid;
    block->meta.size = 0;
    block->meta.num_kv = 0;
    block->meta.state = BLOCK_PARTITIONED;
    block->meta.bid = block_counter_send_next(spill_forward_counter(spill_forward, mid, rid));
    block->meta.flag = 0;

    return block;
}

spill_forward_t *
spill_forward_create(int sid,
    int num_mapper,
    int num_reducer,
    size_t block_size,
    block_counter_send_t *block_counters)
{
    spill_forward_t *spill_forward;
    size_t num_block;
    size_t i;

    if(num_mapper <= 0 || num_reducer <= 0 || block_counters == NULL) {
        fprintf(stderr, "[ERROR]spill_forward.c: invalid spill_forward config\n");
        return NULL;
    }

    if(block_size <= sizeof(struct block_metadata_t)) {
        fprintf(stderr, "[ERROR]spill_forward.c: block_size too small\n");
        return NULL;
    }

    num_block = (size_t)num_mapper * (size_t)num_reducer;
    spill_forward = calloc(1, sizeof(*spill_forward));
    if(spill_forward == NULL) {
        fprintf(stderr, "[ERROR]spill_forward.c: spill_forward alloc failed\n");
        return NULL;
    }

    spill_forward->blocks = calloc(num_block, sizeof(*(spill_forward->blocks)));
    if(spill_forward->blocks == NULL) {
        fprintf(stderr, "[ERROR]spill_forward.c: block table alloc failed\n");
        free(spill_forward);
        return NULL;
    }

    spill_forward->locks = calloc(num_block, sizeof(*(spill_forward->locks)));
    if(spill_forward->locks == NULL) {
        fprintf(stderr, "[ERROR]spill_forward.c: lock table alloc failed\n");
        free(spill_forward->blocks);
        free(spill_forward);
        return NULL;
    }

    spill_forward->sid = sid;
    spill_forward->num_mapper = num_mapper;
    spill_forward->num_reducer = num_reducer;
    spill_forward->block_size = block_size;
    spill_forward->payload_size = block_size - sizeof(struct block_metadata_t);
    spill_forward->block_counters = block_counters;

    /* Per-slot pthread_mutex replaces the original global sem_t write_lock[mid][rid]
     * array: same single-writer serialization, but ownership is local to the
     * spill_forward object and destroyed cleanly in spill_forward_destroy(). */
    for(i = 0; i < num_block; ++i) {
        if(pthread_mutex_init(&(spill_forward->locks[i]), NULL) != 0) {
            fprintf(stderr, "[ERROR]spill_forward.c: mutex init failed\n");
            while(i > 0) {
                --i;
                pthread_mutex_destroy(&(spill_forward->locks[i]));
            }
            free(spill_forward->locks);
            free(spill_forward->blocks);
            free(spill_forward);
            return NULL;
        }
    }

    return spill_forward;
}

void
spill_forward_destroy(spill_forward_t *spill_forward)
{
    size_t num_block;
    size_t i;

    if(spill_forward == NULL) {
        return;
    }

    num_block = (size_t)spill_forward->num_mapper * (size_t)spill_forward->num_reducer;
    for(i = 0; i < num_block; ++i) {
        pthread_mutex_destroy(&(spill_forward->locks[i]));
        free(spill_forward->blocks[i]);
    }

    free(spill_forward->locks);
    free(spill_forward->blocks);
    free(spill_forward);
}

spill_forward_block_t *
spill_forward_fill(spill_forward_t *spill_forward,
    int mid,
    int rid,
    const void *buffer,
    size_t size)
{
    spill_forward_block_t *block;
    spill_forward_block_t *old_block = NULL;
    size_t idx;
    pthread_mutex_t *lock;

    if(!spill_forward_index_valid(spill_forward, mid, rid)) {
        fprintf(stderr, "[ERROR]spill_forward.c: invalid block index (%d, %d)\n", mid, rid);
        return NULL;
    }

    if(size == 0) {
        return NULL;
    }

    if(buffer == NULL) {
        fprintf(stderr, "[ERROR]spill_forward.c: NULL buffer with non-zero size\n");
        return NULL;
    }

    if(size > spill_forward->payload_size) {
        fprintf(stderr, "[ERROR]spill_forward.c: fill size %zu exceeds payload size %zu\n",
            size, spill_forward->payload_size);
        return NULL;
    }

    idx = spill_forward_index(spill_forward, mid, rid);
    lock = spill_forward_lock(spill_forward, mid, rid);
    pthread_mutex_lock(lock);

    block = spill_forward->blocks[idx];
    if(block == NULL) {
        block = spill_forward_block_create(spill_forward, mid, rid);
        if(block == NULL) {
            fprintf(stderr, "[ERROR]spill_forward.c: block alloc failed\n");
            pthread_mutex_unlock(lock);
            return NULL;
        }
        spill_forward->blocks[idx] = block;
    }

    /* Overflow/rotate: the current accumulation block is full.  Detach it so
     * the caller can route it immediately, then start a fresh block.  The new
     * block receives the next monotonic bid from write_send_counter[mid][rid],
     * allowing the receiver to detect stream completeness across multiple blocks. */
    if(block->meta.size + size > spill_forward->payload_size) {
        old_block = block;
        block = spill_forward_block_create(spill_forward, mid, rid);
        if(block == NULL) {
            fprintf(stderr, "[ERROR]spill_forward.c: block alloc failed on rollover\n");
            spill_forward->blocks[idx] = old_block;
            pthread_mutex_unlock(lock);
            return NULL;
        }
        spill_forward->blocks[idx] = block;
    }

    memcpy(((char *)(block + 1)) + block->meta.size, buffer, size);
    block->meta.size += size;
    block->meta.num_kv += (int)(size / sizeof(kv_pair_t));
    pthread_mutex_unlock(lock);

    return old_block;
}

spill_forward_block_t *
spill_forward_flush(spill_forward_t *spill_forward, int mid, int rid)
{
    size_t idx;
    spill_forward_block_t *block;
    pthread_mutex_t *lock;

    if(!spill_forward_index_valid(spill_forward, mid, rid)) {
        fprintf(stderr, "[ERROR]spill_forward.c: invalid block index (%d, %d)\n", mid, rid);
        return NULL;
    }

    idx = spill_forward_index(spill_forward, mid, rid);
    lock = spill_forward_lock(spill_forward, mid, rid);
    pthread_mutex_lock(lock);
    block = spill_forward->blocks[idx];
    spill_forward->blocks[idx] = NULL;
    pthread_mutex_unlock(lock);

    return block;
}

void
spill_forward_block_destroy(spill_forward_block_t *block)
{
    free(block);
}
