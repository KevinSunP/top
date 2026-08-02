#ifndef TOP_CONFIG_H
#define TOP_CONFIG_H

#include <stdint.h>
#include "utils.h"
#include "msg.h"
#include "aggregator/aggregator_array.h"
#include "lib_wrappers/cc_common.h"
#include "rnet/rnet.h"

enum top_mode_t {
    TOP_MODE_NONE = 0,
    TOP_MODE_BYPASS = TOP_MODE_NONE,
    TOP_MODE_REDUCE,
    TOP_MODE_DISTINCT,
    TOP_MODE_SORT
};

enum top_transport_t {
    TOP_TRANSPORT_TCP = 0,
    TOP_TRANSPORT_DPU = 1
};

enum top_partitioner_t {
    TOP_PARTITIONER_HASH = 0,
    TOP_PARTITIONER_RANGE = 1
};

enum top_input_distribution_t {
    TOP_INPUT_UNIFORM = 0,
    TOP_INPUT_ZIPF = 1
};

enum top_analysis_log_level_t {
    TOP_ANALYSIS_LOG_OFF = 0,
    TOP_ANALYSIS_LOG_BLOCK = 1
};

struct top_config {
    /** We currently do not support multiple shuffle rounds,
     * thus the program has only one mode that decides what the workers do.
     */
    enum top_mode_t mode;
    enum top_transport_t transport;
    enum top_partitioner_t partitioner;
    uint64_t block_size;  // max block size
    int num_worker_lcore;   // use how many lcores for worker thread

    /* Shared legacy alias for backward compatibility. */
    aggregator_array_config_t mapper_aggr_config;
    int has_legacy_mapper_aggr_config;

    /* Explicit role-specific mapper aggregation configs. */
    aggregator_array_config_t host_mapper_aggr_config;
    int has_host_mapper_aggr_config;
    aggregator_array_config_t dpu_mapper_aggr_config;
    int has_dpu_mapper_aggr_config;

    aggregator_array_config_t reducer_aggr_config;

    /* Worker configurations */
    double computation_ratio;  // first pass partial computation
    int enable_host_mapper_compute;  // host-only, ignored by DPU runtime
    int enable_spill_back;  // spill back block when network is congested
    const char *topology_path;  // topology indicates whether mapper/reducer is local, and where the others are
    /** Worker threads are switching roles between mapper and reducer worker.
     * This ratio indicates the schedule of this role switch, run how many times
     * before switching to another role.
     */
    int worker_mapper_call_ratio; 
    int worker_read_aggr_call_ratio;

    struct {
        int total_entries;
        int pairs_per_mapper;
        int num_mapper;
        int num_reducer;
        int distinct_keys;
        enum top_input_distribution_t distribution;
        double zipf_skew;
        int uniform_mode;
        int order_mode;
        uint32_t seed;
    } input;

    struct {
        const char *dir;
        const char *prefix;
    } output;

    struct {
        enum top_analysis_log_level_t log_level;
    } analysis;

    /* Comm Channel setup */
    struct {
        const char *server_name;
        /* Topology-owned: filled from the local node entry before init. */
        const char *dev_pci_addr;
        const char *dev_rep_pci_addr;
    } comch;

    /* DMA setup */
    struct {
        /* Topology-owned: filled from the local node entry before init. */
        const char *dev_pci_addr;
    } dma;

    /* RNET setup */
    /* Topology owns the local IP and OOB ports; the remaining transport knobs
     * stay configurable here. */
    struct rnet_config rnet;
};

typedef struct top_config top_config_t;

/* == Worker settings == */

#define MAX_MAPPER_PER_WORKER   32
#define MAX_REDUCER_PER_WORKER  32
#define MAX_WORKER_LCORE 8

/* == Memory sizes == */

#define HOST_WRITE_MMAP_SIZE (2UL * SIZE_GB)
#define HOST_READ_MMAP_SIZE (4UL * SIZE_GB)
#define HOST_IPC_DATA_SIZE (32UL * SIZE_MB)
#define HOST_SPILL_MMAP_SIZE (2UL * SIZE_GB)

#define LOCAL_WRITE_BUF_SIZE (4UL * SIZE_GB)
#define LOCAL_WAIT_BUF_SIZE (4UL * SIZE_GB)
#define LOCAL_SPILL_BUF_SIZE (1UL * SIZE_GB)

/* == Inter thread communications == */

/* DPDK Mempool size */
/** These sizes should increase if the block size is smaller */
#define MAX_DMA_TASK 4096
#define MAX_DMA_DATA MAX_DMA_TASK
#define MAX_WORK_TASK 4096
#define MAX_READ_AGGR_TASK_PER_CORE 4096

/* DPDK Ring queue size */
/** The ring need only hold everything that the mempool have */
#define DMA_RING_SIZE MAX_DMA_TASK
#define WORK_RING_SIZE MAX_WORK_TASK
#define READ_ARRG_RING_SIZE MAX_READ_AGGR_TASK_PER_CORE

/* == Scheduler loop parameters == */

/** The scheduler loops on checking events.
 * Bellow are upper bounds of batch processing of different events.
 */
#define LOOP_CNT_MSG 10
#define LOOP_CNT_DMA_SUBMIT 10
#define LOOP_CNT_DMA_FINISH 10
/** The scheduler will have a timer to check some events,
 * like force flush some pending buffers.
 */
#define LOOP_CHECK_INTERVAL_US 100000

/* == Batch flush settings == */
/** Batching on Comch messages on host.
 * This is because we find that flooding small Comch messsage to host is not sound,
 * and could cause the link to break (connection reset by peer).
 * Logically there is now need for batching, which introduces feedback delay.
 */

/* Host MSG_FREE config */
#define HOST_FREE_MAX_NUM ((CC_MAX_MSG_SIZE - sizeof(struct msg_free_t)) / sizeof(void *))
#define HOST_FREE_FLUSH_NUM 256

/* HOST MSG_WAIT_BATCH config */
#define HOST_WAIT_MAX_NUM ((CC_MAX_MSG_SIZE - sizeof(struct msg_wait_t)) / sizeof(void *))
#define HOST_WAIT_FLUSH_NUM 64

#endif  // TOP_CONFIG_H
