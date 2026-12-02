#ifndef TOP_CTX_H
#define TOP_CTX_H

#include <pthread.h>
#include <signal.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifndef TOP_HOST_WITH_DOCA
#define TOP_HOST_WITH_DOCA 1
#endif
#if TOP_HOST_WITH_DOCA
#include <doca_mmap.h>
#endif

#include <aggregator/aggregator_array.h>
#include <block_counter/block_counter.h>
#include <kv_pair/kv_pair.h>
#if TOP_HOST_WITH_DOCA
#include <lib_wrappers/cc_common.h>
#include <lib_wrappers/dma_common.h>
#endif
#include <mempool/mempool.h>
#include <top_config.h>
#include <topology/topology.h>

struct top_worker_plan {
    int worker_id;
    int cpu_core;
    int *mapper_ids;
    size_t num_mapper_ids;
    int *reducer_ids;
    size_t num_reducer_ids;
};

typedef struct top_worker_plan top_worker_plan_t;

#include <operators/result.h>

struct top_ctx {
    top_config_t config;
    top_membership_t build;
    topology_t *topology;

    int eid;
    int sid;
    int num_mapper;
    int num_reducer;

    int *local_mapper_ids;
    size_t num_local_mapper;
    int *local_reducer_ids;
    size_t num_local_reducer;
    int *mapper_local_index;
    int *reducer_local_index;
    int *reducer_owner_worker;

    top_worker_plan_t *workers;
    int worker_count;

    kv_pair_t *input_data;
    size_t input_kv_count;
    uint64_t max_kv_per_block;

    /* The final reducer aggregation stage.  main() requires it to be
     * hashmap_unlimited: the host produces the exact answer the run is
     * checked against, so it must not be able to drop a record. */
    aggregator_array_t *final_aggregator;
    struct sorter_array *final_sorter;
    top_reducer_result_t *results;

    block_counter_recv_t *tcp_recv_counters;
    block_counter_recv_t *tcp_scope_counters;
    block_counter_recv_t *dpu_recv_counters;
    bool *reducer_completed;

    volatile sig_atomic_t force_quit;

    #if TOP_HOST_WITH_DOCA
    cc_state_t cc_state;
    struct doca_comch_connection *cc_peer;
    dma_state_t dma_state;
    #endif
    struct doca_mmap *host_write_mmap;
    struct doca_mmap *host_read_mmap;
    struct doca_mmap *host_spill_mmap;
    void *host_write_buf;
    void *host_read_buf;
    void *host_spill_buf;
    mempool_t *host_write_pool;
};

typedef struct top_ctx top_ctx_t;

#endif  // TOP_CTX_H
