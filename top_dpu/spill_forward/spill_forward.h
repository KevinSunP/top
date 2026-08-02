#ifndef SPILL_FORWARD_H
#define SPILL_FORWARD_H

#include <stddef.h>
#include <pthread.h>

#include "../block_counter/block_counter.h"
#include "../block_metadata.h"

struct spill_forward_block {
    struct block_metadata_t meta;
    char data[];
};

typedef struct spill_forward_block spill_forward_block_t;

struct spill_forward {
    int sid;
    int num_mapper;
    int num_reducer;
    size_t block_size;
    size_t payload_size;
    block_counter_send_t *block_counters;
    spill_forward_block_t **blocks;
    pthread_mutex_t *locks;
};

typedef struct spill_forward spill_forward_t;

/*
 * The spill_forward buffer is a plain 2D block buffer indexed by (mid, rid).
 * It does not classify records or split one input across multiple blocks.
 * Each (mid, rid) entry has its own internal lock so concurrent workers only
 * serialize when they touch the same slot.
 */
spill_forward_t *spill_forward_create(int sid,
    int num_mapper,
    int num_reducer,
    size_t block_size,
    block_counter_send_t *block_counters);

void spill_forward_destroy(spill_forward_t *spill_forward);

/*
 * Append one contiguous byte range into the active block of (mid, rid).
 * A new block gets its bid immediately from the corresponding
 * write_send_counter(mid, rid) when created.
 * Exact-full is kept in place; rollover happens only when the next append
 * would make the active block size exceed the payload capacity.
 * On rollover, the old block is returned and the new block becomes active.
 *
 * Ownership:
 *   - returned rollover blocks belong to the caller and must be destroyed
 *     with spill_forward_block_destroy() after forwarding.
 *   - the still-active block remains owned by spill_forward until rollover,
 *     flush, or destroy.
 *
 * num_kv tracks floor(size / sizeof(kv_pair_t)) across appended fragments.
 */
spill_forward_block_t *spill_forward_fill(spill_forward_t *spill_forward,
    int mid,
    int rid,
    const void *buffer,
    size_t size);

/* Detach and return the current block of (mid, rid). The caller owns it. */
spill_forward_block_t *spill_forward_flush(spill_forward_t *spill_forward, int mid, int rid);

void spill_forward_block_destroy(spill_forward_block_t *block);

static inline void *spill_forward_block_data(spill_forward_block_t *block)
{
    if(block == NULL) {
        return NULL;
    }

    return (void *)(block + 1);
}

static inline const void *spill_forward_block_data_const(const spill_forward_block_t *block)
{
    if(block == NULL) {
        return NULL;
    }

    return (const void *)(block + 1);
}

#endif  // SPILL_FORWARD_H
