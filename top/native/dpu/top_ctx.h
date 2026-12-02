#ifndef TOP_CTX_H
#define TOP_CTX_H

#include <stdbool.h>
#include <stdint.h>
#include <signal.h>
#include <sys/types.h>
#include <semaphore.h>

#include <block_metadata.h>
#include <analysis/observation.h>
#include <analysis/trace.h>
#include <alpha_controller/alpha_controller.h>
#include <top_config.h>
#include <aggregator/aggregator_array.h>
#include <lib_wrappers/dma_common.h>
#include <lib_wrappers/cc_common.h>
#include <block_counter/block_counter.h>
#include <mempool/mempool.h>
#include <msg.h>
#include <rnet/rnet.h>
#include <sorter/sorter_array.h>
#include <spill_forward/spill_forward.h>
#include <topology/topology.h>

#include <doca_mmap.h>
#include <rte_mempool.h>
#include <rte_ring.h>

struct top_ctx {
    /* == TOP config == */
    top_config_t config;
    top_membership_t build;
    top_topk_t *query_write_topk[MAX_WORKER_LCORE];
    top_topk_t *query_read_topk;
    size_t query_topk_reducers;

    /* == Shuffle info == */
    /** The whole program should only have 1 shuffle running.
     * So, this state is of the newest, and the only shuffle.
     */
    int eid;  // executor id, usually a map-reduce framework attribute and not changed
    int sid;  // shuffle id (current implementation, the first, usually 0)
    int num_mapper;  // current implementation, first shuffle, usually 32
    int num_reducer;  // current implementation, first shuffle, usually 32

    /* Global stop flag */
    /** Set when Ctrl+C pressed and SIGTERM received */
    volatile sig_atomic_t force_quit;

    /* == Host Communications == */

    /* DOCA Comch wrapper state (Comch PE is privately owned inside cc_state) */
    cc_state_t cc_state;
    struct doca_comch_connection *cc_peer;

    /* DOCA DMA wrapper state */
    dma_state_t dma_state;

    /* == Memory layout == */

    uint64_t max_kv_per_block;  // linked with block_size configuration
    size_t max_write_task_size;  // linked with block_size configuration, should be deprecated

    /* Memory pools */
    /** WRITE mempool holds the partitioned blocks from the Host. */
    void *local_write_buf;
    mempool_t *local_write_buf_mempool;
    /** WAIT mempool holds the reducer-side computed and ready for DMA blocks. */
    void *local_wait_buf;
    mempool_t *local_wait_buf_mempool;
    /** Host READ mmap memory is managed by DPU. */
    void *remote_read_data;
    size_t remote_read_data_size;
    mempool_t *remote_read_data_mempool;

    /* Related DOCA mmaps */
    struct doca_mmap *write_data_mmap;  // host write mmap, for DMA
    struct doca_mmap *read_data_mmap;  // host read mmap, for DMA
    struct doca_mmap *local_write_buf_mmap;  // DPU write mmap
    struct doca_mmap *local_wait_buf_mmap;  // DPU wait mmap

    /* == Inter thread communications == */

    /* NOTE: Declaring elsewhere, or static, seems to make rte runtime feel ambiguous */
    struct rte_mempool *dma_task_pool;  // holds dma_task_t
    struct rte_mempool *dma_task_data_pool;  // holds dma_task_data_t
    /* DPDK rings */
    struct rte_ring *dma_ring;  // DMA tasks waiting for submission
    struct rte_ring *work_ring;  // all workers share the same work_ring
    struct rte_ring *read_aggr_ring[MAX_WORKER_LCORE];  // heap-backed reducer input blocks

    /* Block counters */
    /* Counters for receive flows from the mapper Host */
    block_counter_recv_t write_recv_counter[2 * MAX_MAPPER_PER_WORKER][2 * MAX_REDUCER_PER_WORKER];
    /* Counters for receive flows from the mapper DPUs */
    block_counter_recv_t read_recv_counter[2 * MAX_MAPPER_PER_WORKER][2 * MAX_REDUCER_PER_WORKER];
    /* Reducer-private completed mapper-flow count for DPU->DPU read stage */
    int read_completed_flows[2 * MAX_REDUCER_PER_WORKER];
    /* Counters for send flows to the receiver DPUs */
    block_counter_send_t write_send_counter[2 * MAX_MAPPER_PER_WORKER][2 * MAX_REDUCER_PER_WORKER];
    /* Counters for send flows to the receiver Host */
    block_counter_send_t wait_send_counter[2 * MAX_REDUCER_PER_WORKER];
    /* == Spill structures == */
    spill_forward_t *spill_forward;

    /* == Spill-back structures == */
    /* Local structures */
    void *local_spill_buf;
    mempool_t *local_spill_buf_mempool;
    struct doca_mmap *local_spill_buf_mmap;  // local spill mmap
    /* Remote structures */
    void *remote_spill_data;
    size_t remote_spill_data_size;
    mempool_t *remote_spill_data_mempool;
    struct doca_mmap *spill_data_mmap;  // host spill mmap
    /* Spill info */
    struct rte_ring *spill_ring;
    struct spill_back_entry *spill_entries; /* indexed by remote spill slot */
    int spilled_total_cnt;
    int spilled_current_cnt;

    /* == Worker management == */
    int configured_worker_cnt;
    int worker_cnt;  // actual launched worker count
    sem_t worker_all_started;  // sync on worker_count
    bool worker_all_started_initialized;

    /* == Aggregators == */
    aggregator_array_t *write_aggregator;
    aggregator_array_t *read_aggregator;

    /* == Sorters == */
    sorter_array_t *read_sorter;

    /* == RNET structures == */
    topology_t *topology;
    bool rnet_ready;
    top_observation_t obs;
    _Atomic(uint64_t) watchdog_progress;
    top_trace_t trace;
    alpha_controller_t alpha_controller;
    alpha_estimators_t alpha_estimators;

    /* == Batched messages == */

    /* Host MSG_FREE */
    struct msg_free_t *host_msg_free;
    void **host_msg_free_addrs;
    char host_msg_free_buf[CC_MAX_MSG_SIZE];

    /* HOST MSG_WAIT */
    struct msg_wait_batch_t *host_msg_wait_batch;
    struct msg_wait_t *host_msg_waits;
    char host_msg_wait_batch_buf[CC_MAX_MSG_SIZE];
};

typedef struct top_ctx top_ctx_t;

#endif  // TOP_CTX_H
