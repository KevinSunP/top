#include <partitioner/partitioner.h>

#include <limits.h>
#include <stdlib.h>
#include <string.h>
#include <partitioner/spark_partition.h>

struct partitioner {
    int sid;
    int mid;
    int num_reducer;
    uint64_t block_size;
    int max_kv_per_block;
    enum top_partitioner_t type;
    block_counter_send_t *flow_counters;
    struct block_metadata_t **pending_blocks;
    int flush_cursor;
    int spark_mode;
    int *bounds;
    size_t num_bounds;
    int failed;
};

static int
partitioner_hash_rid(const partitioner_t *partitioner, uint32_t key)
{
    return (int)(key % (uint32_t)partitioner->num_reducer);
}

static int
partitioner_range_rid(const partitioner_t *partitioner, uint32_t key)
{
    uint64_t domain;
    uint64_t range_width;
    uint64_t rid;

    domain = (uint64_t)INT_MAX + 1U;
    range_width = (domain + (uint64_t)partitioner->num_reducer - 1U) /
        (uint64_t)partitioner->num_reducer;
    if(range_width == 0) {
        return 0;
    }

    rid = (uint64_t)key / range_width;
    if(rid >= (uint64_t)partitioner->num_reducer) {
        rid = (uint64_t)partitioner->num_reducer - 1U;
    }

    return (int)rid;
}

static int
partitioner_pick_rid(const partitioner_t *partitioner, const kv_pair_t *pair)
{
    uint32_t key;

    if(partitioner == NULL || pair == NULL || partitioner->num_reducer <= 0) {
        return -1;
    }

    if(partitioner->type == TOP_PARTITIONER_CONSTANT) return 0;
    if(partitioner->spark_mode)
        return spark_partition(pair->key, pair->val, partitioner->num_reducer,
            partitioner->spark_mode == 2, partitioner->bounds,
            partitioner->type == TOP_PARTITIONER_RANGE ? (int)partitioner->num_bounds : -1);
    key = (uint32_t)pair->key;
    if(partitioner->type == TOP_PARTITIONER_RANGE) {
        return partitioner_range_rid(partitioner, key);
    }

    return partitioner_hash_rid(partitioner, key);
}

static struct block_metadata_t *
partitioner_alloc_block(const partitioner_t *partitioner, int rid)
{
    struct block_metadata_t *block_meta;

    if(partitioner == NULL || rid < 0 || rid >= partitioner->num_reducer) {
        return NULL;
    }

    block_meta = (struct block_metadata_t *)malloc(
        (size_t)partitioner->block_size);
    if(block_meta == NULL) {
        return NULL;
    }

    memset(block_meta, 0, (size_t)partitioner->block_size);
    block_meta->sid = partitioner->sid;
    block_meta->mid = partitioner->mid;
    block_meta->rid = rid;
    block_meta->state = BLOCK_PARTITIONED;
    block_meta->bid = block_counter_send_next(
        &(partitioner->flow_counters[rid]));
    return block_meta;
}

partitioner_t *
partitioner_create(int sid, int mid, int num_reducer, uint64_t block_size,
    enum top_partitioner_t type, block_counter_send_t *flow_counters)
{
    partitioner_t *partitioner;
    uint64_t payload_bytes;
    uint64_t max_kv;

    if(num_reducer <= 0 || block_size <= sizeof(struct block_metadata_t) ||
        flow_counters == NULL) {
        return NULL;
    }

    payload_bytes = block_size - sizeof(struct block_metadata_t);
    max_kv = payload_bytes / sizeof(kv_pair_t);
    if(max_kv == 0 || max_kv > INT_MAX) {
        return NULL;
    }

    partitioner = (partitioner_t *)calloc(1, sizeof(*partitioner));
    if(partitioner == NULL) {
        return NULL;
    }

    partitioner->pending_blocks = (struct block_metadata_t **)calloc(
        (size_t)num_reducer, sizeof(*(partitioner->pending_blocks)));
    if(partitioner->pending_blocks == NULL) {
        free(partitioner);
        return NULL;
    }

    partitioner->sid = sid;
    partitioner->mid = mid;
    partitioner->num_reducer = num_reducer;
    partitioner->block_size = block_size;
    partitioner->max_kv_per_block = (int)max_kv;
    partitioner->type = type;
    partitioner->flow_counters = flow_counters;
    partitioner->flush_cursor = 0;
    return partitioner;
}

void
partitioner_destroy(partitioner_t **partitioner_ptr)
{
    partitioner_t *partitioner;

    if(partitioner_ptr == NULL || *partitioner_ptr == NULL) {
        return;
    }

    partitioner = *partitioner_ptr;
    for(int rid = 0; rid < partitioner->num_reducer; ++rid) {
        free(partitioner->pending_blocks[rid]);
    }
    free(partitioner->bounds);
    free(partitioner->pending_blocks);
    free(partitioner);
    *partitioner_ptr = NULL;
}

struct block_metadata_t *
partitioner_insert(partitioner_t *partitioner, const kv_pair_t *pair)
{
    struct block_metadata_t *block_meta;
    kv_pair_t *kv_arr;
    int rid;
    int num_kv;

    rid = partitioner_pick_rid(partitioner, pair);
    if(rid < 0) {
        return NULL;
    }

    block_meta = partitioner->pending_blocks[rid];
    if(block_meta == NULL) {
        block_meta = partitioner_alloc_block(partitioner, rid);
        if(block_meta == NULL) {
            partitioner->failed = 1;
            return NULL;
        }
        partitioner->pending_blocks[rid] = block_meta;
    }

    num_kv = block_meta->num_kv;
    kv_arr = (kv_pair_t *)(block_meta + 1);
    kv_arr[num_kv] = *pair;
    ++num_kv;
    block_meta->num_kv = num_kv;
    block_meta->size = (size_t)num_kv * sizeof(kv_pair_t);

    if(num_kv >= partitioner->max_kv_per_block) {
        partitioner->pending_blocks[rid] = NULL;
        return block_meta;
    }

    return NULL;
}

struct block_metadata_t *
partitioner_take_pending(partitioner_t *partitioner)
{
    struct block_metadata_t *block_meta;

    if(partitioner == NULL) {
        return NULL;
    }

    for(int i = 0; i < partitioner->num_reducer; ++i) {
        int rid = (partitioner->flush_cursor + i) % partitioner->num_reducer;

        block_meta = partitioner->pending_blocks[rid];
        if(block_meta != NULL) {
            partitioner->pending_blocks[rid] = NULL;
            partitioner->flush_cursor = (rid + 1) % partitioner->num_reducer;
            return block_meta;
        }
    }

    return NULL;
}

int partitioner_set_spark(partitioner_t *p, int distinct, const int *bounds, int n)
{
    if(n < 0 || n >= p->num_reducer) return -1;
    if(n) {
        p->bounds = malloc((size_t)n * sizeof(int));
        if(!p->bounds) return -1;
        memcpy(p->bounds, bounds, (size_t)n * sizeof(int));
    }
    p->num_bounds = (size_t)n;
    p->spark_mode = distinct ? 2 : 1;
    return 0;
}
int partitioner_failed(const partitioner_t *p) { return p->failed; }
