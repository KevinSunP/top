#ifndef BLOCK_METADATA_H
#define BLOCK_METADATA_H

#include <sys/types.h>
#include <stdint.h>

/* Data block structure */

#define BLOCK_META_FLAG_FIN (1U << 0)
/* Mapper remainder: untouched originals, rejects, historical evictions or
 * intermediate FLUSH output. Some records may already be partially combined.
 * The DPU reducer forwards these to the final Host reducer without inserting
 * them again. Original selection is measured separately in top_observation_t;
 * this flag is a routing decision, not a computation-history indicator. */
#define BLOCK_META_FLAG_BYPASS (1U << 1)

enum block_state_t {
    BLOCK_PARTITIONED = 1,
    BLOCK_LOCAL_AGGREGATE_DUMP,
    BLOCK_TRANSFERRED,
    BLOCK_REMOTE_AGGREGATE_DUMP,
    BLOCK_SPILLED_BACK,
    BLOCK_SPILLED_RETRIEVE,
};

typedef struct block_metadata_t {
    int sid;
    int mid;
    int rid;

    size_t size;
    int num_kv;

    enum block_state_t state;
    int bid;

    uint32_t flag;
} block_metadata_t;

#endif  // BLOCK_METADATA_H
