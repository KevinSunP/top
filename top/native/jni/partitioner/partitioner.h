#ifndef PARTITIONER_H
#define PARTITIONER_H

#include <stdint.h>

#include <block_counter/block_counter.h>
#include <block_metadata.h>
#include <kv_pair/kv_pair.h>
#include <top_config.h>

struct partitioner;

typedef struct partitioner partitioner_t;

partitioner_t *partitioner_create(int sid, int mid, int num_reducer,
    uint64_t block_size, enum top_partitioner_t type,
    block_counter_send_t *flow_counters);

void partitioner_destroy(partitioner_t **partitioner_ptr);

struct block_metadata_t *partitioner_insert(partitioner_t *partitioner,
    const kv_pair_t *pair);

struct block_metadata_t *partitioner_take_pending(partitioner_t *partitioner);

int partitioner_set_spark(partitioner_t *, int distinct, const int *bounds, int n);
int partitioner_failed(const partitioner_t *);

#endif  // PARTITIONER_H
