#ifndef TOP_CONFIG_H
#define TOP_CONFIG_H

#include <stdint.h>
#include "utils.h"
#include "aggregator/aggregator_array.h"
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
    enum top_mode_t mode;
    enum top_transport_t transport;
    enum top_partitioner_t partitioner;
    uint64_t block_size;  // max block size
    int num_worker_lcore;   // host worker thread count

    /* Shared legacy alias for backward compatibility. */
    aggregator_array_config_t mapper_aggr_config;
    int has_legacy_mapper_aggr_config;

    /* Explicit role-specific mapper aggregation configs. */
    aggregator_array_config_t host_mapper_aggr_config;
    int has_host_mapper_aggr_config;
    aggregator_array_config_t dpu_mapper_aggr_config;
    int has_dpu_mapper_aggr_config;

    aggregator_array_config_t reducer_aggr_config;

    double computation_ratio;
    int enable_host_mapper_compute;
    /* Legacy DPU-side key retained for compatibility. */
    int enable_spill_back;
    const char *topology_path;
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

    struct {
        const char *server_name;
        const char *dev_pci_addr;
        const char *dev_rep_pci_addr;
    } comch;

    struct {
        const char *dev_pci_addr;
    } dma;

    /* Kept only for parser/topology compatibility in the host tree. */
    struct rnet_config rnet;
};

typedef struct top_config top_config_t;

#define HOST_WRITE_MMAP_SIZE (2UL * SIZE_GB)
#define HOST_READ_MMAP_SIZE (4UL * SIZE_GB)
#define HOST_SPILL_MMAP_SIZE (2UL * SIZE_GB)

#define TOP_MAX_WORKER 64
#define TOP_MAX_BATCH_WRITE_TASK 128

#endif  // TOP_CONFIG_H
