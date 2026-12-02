#ifndef TOP_CONFIG_SCHEMA_H
#define TOP_CONFIG_SCHEMA_H

#include <stdint.h>
#include <operators/filter.h>
#include <operators/query.h>
#include <utils.h>
#include <aggregator/aggregator_array.h>
#include <rnet/rnet.h>

enum top_mode_t {
    TOP_MODE_NONE = 0,
    TOP_MODE_BYPASS = TOP_MODE_NONE,
    TOP_MODE_REDUCE,
    TOP_MODE_DISTINCT,
    TOP_MODE_SORT,
    TOP_MODE_FILTER,
    TOP_MODE_TOPK,
    TOP_MODE_SKYLINE,
    TOP_MODE_SEMIJOIN
};

enum top_transport_t {
    TOP_TRANSPORT_TCP = 0,
    TOP_TRANSPORT_DPU = 1
};

enum top_partitioner_t {
    TOP_PARTITIONER_HASH = 0,
    TOP_PARTITIONER_RANGE = 1,
    TOP_PARTITIONER_CONSTANT = 2
};

enum top_input_distribution_t {
    TOP_INPUT_UNIFORM = 0,
    TOP_INPUT_ZIPF = 1
};

enum top_analysis_log_level_t {
    TOP_ANALYSIS_LOG_OFF = 0,
    TOP_ANALYSIS_LOG_BLOCK = 1
};

enum top_alpha_mode_t {
    TOP_ALPHA_STATIC = 0,
    TOP_ALPHA_PASSIVE = 1,
    TOP_ALPHA_ACTIVE = 2
};

enum top_validation_mode_t {
    TOP_VALIDATION_NONE = 0,
    TOP_VALIDATION_HOST = 1,
    TOP_VALIDATION_MASTER = 2
};

struct top_config {
    enum top_mode_t mode;
    top_filter_t filter;
    top_query_config_t query;
    int filter_receiver_compute;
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

    /* Shared legacy alias for backward compatibility. */
    aggregator_array_config_t reducer_aggr_config;
    int has_legacy_reducer_aggr_config;

    /* Explicit role-specific reducer aggregation configs. */
    aggregator_array_config_t host_reducer_aggr_config;
    int has_host_reducer_aggr_config;
    aggregator_array_config_t dpu_reducer_aggr_config;
    int has_dpu_reducer_aggr_config;

    /* Independent first-pass mapper compute fractions, each in [0, 1]. */
    double host_mapper_computation_ratio;
    double dpu_mapper_computation_ratio;
    int enable_host_mapper_compute;
    /* Legacy DPU-side key retained for compatibility. */
    int enable_spill_back;
    const char *topology_path;
    int worker_mapper_call_ratio;
    int worker_read_aggr_call_ratio;

    /** Alpha is a DPU-side mechanism. top_host parses and validates these keys
     * so one config file can be shared with top_dpu. They do not alter the Host
     * data path or run a controller on the Host.
     */
    struct {
        enum top_alpha_mode_t mode;
        double fixed_value;
        uint32_t control_interval_ms;
        double ewma_weight;
        uint64_t queue_low_bytes;
        uint64_t queue_high_bytes;
        double network_rate_bytes_per_sec;
        double input_rate_bytes_per_sec;
        double compute_rate_bytes_per_sec;
        double output_ratio;
        double completion_slack;
        double estimator_busy_threshold;
        uint32_t estimator_min_samples;
        double estimator_output_tolerance;
        uint32_t estimator_output_stable_windows;
    } alpha;

    /* Parsed for config-file compatibility; the DPU owns the watchdog. */
    struct {
        uint32_t stall_timeout_ms;
    } watchdog;

    /* Parsed for config-file compatibility; the DPU owns the trace. */
    struct {
        int enable;
        int write_enable;
        double alpha_ewma_weight;
        uint32_t interval_ms;
        const char *path;
    } trace;

    /** Token-bucket limiters, per node and off at 0.  They model a controlled
     * environment and are never consulted by an adaptive algorithm.
     */
    struct {
        uint64_t rate_limit_bytes_per_sec;
        uint64_t rate_limit_burst_bytes;
    } host_input;

    struct {
        uint64_t rate_limit_pairs_per_sec;
        uint64_t rate_limit_burst_pairs;
    } host_reducer;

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
        int write_results;
    } output;

    enum top_validation_mode_t validation_mode;
    struct {
        const char *control_dir;
    } run;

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

#endif
