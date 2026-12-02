#include <initialize/top_init.h>
#include <initialize/remote_region.h>
#include <spill_back/spill_back.h>

#include <analysis/analysis.h>
#include <block_metadata.h>
#include <configure/top_config_parser.h>
#include <kv_pair/kv_pair.h>
#include <lib_wrappers/doca_core_common.h>
#include <thread_msg.h>

#include <doca_error.h>
#include <doca_log.h>
#include <rte_common.h>
#include <rte_eal.h>
#include <rte_lcore.h>
#include <rte_mempool.h>

#include <inttypes.h>
#include <errno.h>
#include <stddef.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

DOCA_LOG_REGISTER(TOP_INIT)

static top_ctx_t *g_signal_ctx;
static top_ctx_t *g_rnet_ctx;
static bool g_log_backend_ready;

static void
top_signal_handler(int signo)
{
    (void)signo;

    if(g_signal_ctx != NULL) {
        g_signal_ctx->force_quit = true;
    }
}

static int
top_register_signal_handlers(top_ctx_t *ctx)
{
    struct sigaction sa;

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = top_signal_handler;
    sigemptyset(&sa.sa_mask);

    g_signal_ctx = ctx;
    if(sigaction(SIGINT, &sa, NULL) != 0 ||
        sigaction(SIGTERM, &sa, NULL) != 0) {
        return -1;
    }

    return 0;
}

static int
top_count_available_worker_lcores(void)
{
    unsigned int lcore_id;
    int count = 0;

    RTE_LCORE_FOREACH_WORKER(lcore_id) {
        ++count;
    }

    return count;
}

static int
top_effective_worker_cnt(const top_ctx_t *ctx)
{
    int requested_worker_cnt;
    int available_worker_lcores;
    int max_worker_cnt;
    /* OOB, TX and CQ share the last worker lcore's CPU. */
    const int rnet_reserved_cpus = 1;

    if(ctx == NULL) {
        return 0;
    }

    requested_worker_cnt = ctx->config.num_worker_lcore;
    if(ctx->topology == NULL || ctx->topology->num_nodes <= 1) {
        return requested_worker_cnt;
    }

    available_worker_lcores = top_count_available_worker_lcores();
    max_worker_cnt = available_worker_lcores - rnet_reserved_cpus;
    if(max_worker_cnt < 1) {
        max_worker_cnt = 1;
    }

    if(requested_worker_cnt > max_worker_cnt) {
        DOCA_LOG_WARN("Distributed run requested %d worker lcores, capping to %d (available_worker_lcores=%d) to reserve CPU capacity for RNET threads",
            requested_worker_cnt, max_worker_cnt, available_worker_lcores);
        return max_worker_cnt;
    }

    return requested_worker_cnt;
}

static int
top_worker_route_count(const top_ctx_t *ctx)
{
    if(ctx == NULL) {
        return 0;
    }

    if(ctx->worker_cnt > 0) {
        return ctx->worker_cnt;
    }

    return ctx->configured_worker_cnt;
}

static size_t
top_block_total_size(const struct block_metadata_t *block_meta)
{
    return sizeof(struct block_metadata_t) + block_meta->size;
}

static struct block_metadata_t *
top_heap_copy_block(const top_ctx_t *ctx, const struct block_metadata_t *block_meta)
{
    struct block_metadata_t *copy;
    size_t total_size;

    if(ctx == NULL || block_meta == NULL) {
        return NULL;
    }

    total_size = top_block_total_size(block_meta);
    if(total_size > (size_t)ctx->config.block_size) {
        return NULL;
    }

    copy = (struct block_metadata_t *)malloc((size_t)ctx->config.block_size);
    if(copy == NULL) {
        return NULL;
    }

    memcpy(copy, block_meta, total_size);
    return copy;
}

static int
top_replace_owned_string(const char *src, const char **dst)
{
    char *dup;
    size_t len;

    if(src == NULL || dst == NULL) {
        return -1;
    }

    len = strlen(src) + 1;
    dup = (char *)malloc(len);
    if(dup == NULL) {
        return -1;
    }
    memcpy(dup, src, len);

    free((void *)*dst);
    *dst = dup;
    return 0;
}

static void
top_prepare_runtime_state(top_ctx_t *ctx)
{
    ctx->eid = -1;
    ctx->sid = 0;
    ctx->num_mapper = 0;
    ctx->num_reducer = 0;
    ctx->force_quit = 0;

    memset(&ctx->cc_state, 0, sizeof(ctx->cc_state));
    ctx->cc_peer = NULL;
    memset(&ctx->dma_state, 0, sizeof(ctx->dma_state));

    ctx->max_kv_per_block = 0;
    ctx->max_write_task_size = 0;

    ctx->local_write_buf = NULL;
    ctx->local_write_buf_mempool = NULL;
    ctx->local_wait_buf = NULL;
    ctx->local_wait_buf_mempool = NULL;
    ctx->remote_read_data = NULL;
    ctx->remote_read_data_size = 0;
    ctx->remote_read_data_mempool = NULL;

    ctx->write_data_mmap = NULL;
    ctx->read_data_mmap = NULL;
    ctx->local_write_buf_mmap = NULL;
    ctx->local_wait_buf_mmap = NULL;

    ctx->dma_task_pool = NULL;
    ctx->dma_task_data_pool = NULL;
    ctx->dma_ring = NULL;
    ctx->work_ring = NULL;
    memset(ctx->read_aggr_ring, 0, sizeof(ctx->read_aggr_ring));

    ctx->spill_forward = NULL;

    ctx->local_spill_buf = NULL;
    ctx->local_spill_buf_mempool = NULL;
    ctx->local_spill_buf_mmap = NULL;
    ctx->remote_spill_data = NULL;
    ctx->remote_spill_data_size = 0;
    ctx->remote_spill_data_mempool = NULL;
    ctx->spill_data_mmap = NULL;
    ctx->spill_ring = NULL;
    ctx->spill_entries = NULL;
    ctx->spilled_total_cnt = 0;
    ctx->spilled_current_cnt = 0;

    ctx->configured_worker_cnt = 0;
    ctx->worker_cnt = 0;
    ctx->worker_all_started_initialized = false;

    ctx->write_aggregator = NULL;
    ctx->read_aggregator = NULL;
    memset(ctx->query_write_topk, 0, sizeof(ctx->query_write_topk));
    ctx->query_read_topk = NULL;
    ctx->query_topk_reducers = 0;

    ctx->read_sorter = NULL;

    ctx->topology = NULL;
    ctx->rnet_ready = false;

    memset(ctx->host_msg_free_buf, 0, sizeof(ctx->host_msg_free_buf));
    ctx->host_msg_free = NULL;
    ctx->host_msg_free_addrs = NULL;
    memset(ctx->host_msg_wait_batch_buf, 0, sizeof(ctx->host_msg_wait_batch_buf));
    ctx->host_msg_wait_batch = NULL;
    ctx->host_msg_waits = NULL;
}

static int
top_validate_base_config(const top_ctx_t *ctx)
{
    int available_worker_lcores;

    if(ctx == NULL) {
        fprintf(stderr, "top_init: NULL context\n");
        return -1;
    }

    if(ctx->config.mode < TOP_MODE_BYPASS ||
        ctx->config.mode > TOP_MODE_SEMIJOIN) {
        fprintf(stderr, "top_init: invalid mode=%d\n", ctx->config.mode);
        return -1;
    }

    if(ctx->config.block_size <= sizeof(struct block_metadata_t)) {
        fprintf(stderr, "top_init: invalid block_size=%" PRIu64 "\n",
            ctx->config.block_size);
        return -1;
    }

    if(ctx->config.block_size > UINT32_MAX) {
        fprintf(stderr,
            "top_init: block_size=%" PRIu64 " exceeds supported RNET/DMA transfer metadata width\n",
            ctx->config.block_size);
        return -1;
    }

    if(ctx->config.num_worker_lcore <= 0 ||
        ctx->config.num_worker_lcore > MAX_WORKER_LCORE) {
        fprintf(stderr, "top_init: invalid num_worker_lcore=%d\n",
            ctx->config.num_worker_lcore);
        return -1;
    }

    available_worker_lcores = top_count_available_worker_lcores();
    if(available_worker_lcores < ctx->config.num_worker_lcore) {
        fprintf(stderr,
            "top_init: config requests %d worker lcores, but DPDK EAL exposes only %d worker lcores\n",
            ctx->config.num_worker_lcore, available_worker_lcores);
        return -1;
    }

    if(ctx->config.host_mapper_computation_ratio < 0.0 ||
        ctx->config.host_mapper_computation_ratio > 1.0 ||
        ctx->config.dpu_mapper_computation_ratio < 0.0 ||
        ctx->config.dpu_mapper_computation_ratio > 1.0) {
        fprintf(stderr,
            "top_init: mapper computation ratios must be within [0, 1] "
            "(host=%f dpu=%f)\n",
            ctx->config.host_mapper_computation_ratio,
            ctx->config.dpu_mapper_computation_ratio);
        return -1;
    }

    if(ctx->config.worker_mapper_call_ratio < 0 ||
        ctx->config.worker_read_aggr_call_ratio < 0) {
        fprintf(stderr,
            "top_init: worker call ratios must be non-negative (mapper=%d read=%d)\n",
            ctx->config.worker_mapper_call_ratio,
            ctx->config.worker_read_aggr_call_ratio);
        return -1;
    }

    if(ctx->config.topology_path == NULL ||
        ctx->config.topology_path[0] == '\0') {
        fprintf(stderr, "top_init: topology_path is mandatory\n");
        return -1;
    }

    return 0;
}

static int
top_log_backend_init(void)
{
    doca_error_t result;

    if(g_log_backend_ready) {
        return 0;
    }

    result = doca_log_backend_create_standard();
    if(result != DOCA_SUCCESS) {
        fprintf(stderr, "top_init: failed to create DOCA log backend: %s\n",
            doca_error_get_descr(result));
        return -1;
    }

    g_log_backend_ready = true;
    return 0;
}

static int
top_validate_round_dimensions(const top_ctx_t *ctx)
{
    if(ctx->num_mapper <= 0 ||
        ctx->num_mapper > 2 * MAX_MAPPER_PER_WORKER) {
        DOCA_LOG_ERR("Invalid num_mapper %d", ctx->num_mapper);
        return -1;
    }

    if(ctx->num_reducer <= 0 ||
        ctx->num_reducer > 2 * MAX_REDUCER_PER_WORKER) {
        DOCA_LOG_ERR("Invalid num_reducer %d", ctx->num_reducer);
        return -1;
    }

    return 0;
}

static int
top_normalize_rnet_config(top_ctx_t *ctx)
{
    if(ctx->config.rnet.local_ip == NULL ||
        ctx->config.rnet.local_ip[0] == '\0') {
        DOCA_LOG_ERR("Topology did not provide a local RNET IP");
        return -1;
    }

    /*
     * TOP sends the serialized block_metadata_t together with the KV payload
     * through RNET, so RNET's payload capacity must cover the full TOP block.
     */
    if(ctx->config.block_size > UINT32_MAX - sizeof(struct block_metadata_t)) {
        DOCA_LOG_ERR("TOP block_size=%" PRIu64 " is too large for RNET slot sizing",
            ctx->config.block_size);
        return -1;
    }
    ctx->config.rnet.block_size = (uint32_t)ctx->config.block_size +
        (uint32_t)sizeof(struct block_metadata_t);

    /* Apply RNET defaults for zero-valued experiment knobs */
    if(ctx->config.rnet.send_pool_blocks == 0)
        ctx->config.rnet.send_pool_blocks = RNET_DEFAULT_SEND_BLOCKS;
    if(ctx->config.rnet.recv_slots_per_peer == 0)
        ctx->config.rnet.recv_slots_per_peer = RNET_DEFAULT_RECV_SLOTS;
    if(ctx->config.rnet.initial_credits == 0)
        ctx->config.rnet.initial_credits = RNET_DEFAULT_INITIAL_CREDITS;
    if(ctx->config.rnet.send_queue_depth == 0)
        ctx->config.rnet.send_queue_depth = RNET_DEFAULT_QUEUE_DEPTH;
    if(ctx->config.rnet.recv_queue_depth == 0)
        ctx->config.rnet.recv_queue_depth = RNET_DEFAULT_QUEUE_DEPTH;
    if(ctx->config.rnet.max_pending_per_peer == 0)
        ctx->config.rnet.max_pending_per_peer = RNET_DEFAULT_QUEUE_DEPTH;

    return 0;
}

static void
top_alpha_estimators_init(top_ctx_t *ctx)
{
    alpha_estimators_t *est = &ctx->alpha_estimators;

    /* The shrink ratio needs a floor on volume so a single early block cannot
     * look stable, but the real gate is that the measurement has stopped
     * climbing.  Sizing that gate from the aggregator's capacity does not
     * work: a job whose entire input is smaller than a few times its
     * aggregator would never reach it, which is the normal case here. */
    alpha_estimators_init(est,
        (ctx->config.alpha.ewma_weight > 0.0) ?
            ctx->config.alpha.ewma_weight : 0.2,
        ctx->config.alpha.estimator_busy_threshold,
        ctx->config.alpha.estimator_min_samples,
        (double)ctx->config.rnet.link_rate_bytes_per_sec,
        ctx->max_kv_per_block * sizeof(kv_pair_t),
        ctx->config.alpha.estimator_output_tolerance,
        ctx->config.alpha.estimator_output_stable_windows);

    /* A nonzero config value pins the quantity and the estimate is ignored.
     * Supported, but not the normal path: a pinned number is a claim about
     * the environment that nothing will check. */
    est->pin_network_rate = ctx->config.alpha.network_rate_bytes_per_sec;
    est->pin_input_rate = ctx->config.alpha.input_rate_bytes_per_sec;
    est->pin_compute_rate = ctx->config.alpha.compute_rate_bytes_per_sec;
    est->pin_output_ratio = ctx->config.alpha.output_ratio;
}

static int
top_alpha_controller_init(top_ctx_t *ctx)
{
    alpha_controller_config_t cfg;

    memset(&cfg, 0, sizeof(cfg));
    ctx->obs.enabled = ctx->config.trace.enable;
    atomic_flag_clear(&ctx->obs.lock);
    cfg.active = ctx->config.alpha.mode == TOP_ALPHA_ACTIVE;
    cfg.initial_alpha = ctx->config.alpha.fixed_value;
    cfg.ewma_weight = (ctx->config.alpha.ewma_weight > 0.0) ?
        ctx->config.alpha.ewma_weight : 0.2;
    cfg.queue_low_bytes = ctx->config.alpha.queue_low_bytes;
    if(cfg.queue_low_bytes == 0)
        cfg.queue_low_bytes = 2 * (uint64_t)ctx->config.rnet.block_size;
    cfg.queue_high_bytes = ctx->config.alpha.queue_high_bytes;
    if(cfg.queue_high_bytes == 0)
        cfg.queue_high_bytes = 2 * cfg.queue_low_bytes;
    cfg.completion_slack = (ctx->config.alpha.completion_slack > 0.0) ?
        ctx->config.alpha.completion_slack : 0.1;

    if(alpha_controller_init(&ctx->alpha_controller, &cfg) < 0) {
        DOCA_LOG_ERR("Invalid alpha controller configuration");
        return -1;
    }
    ctx->config.alpha.control_interval_ms =
        (ctx->config.alpha.control_interval_ms > 0) ?
        ctx->config.alpha.control_interval_ms : 100;
    /* Dividing by busy time already prevents an idle stage from looking
     * slow, so this only has to throw out windows too quiet to measure.
     * A high value here would reject every window of a stage that is
     * legitimately busy only part of the time, such as DPU compute. */
    if(ctx->config.alpha.estimator_busy_threshold <= 0.0 ||
        ctx->config.alpha.estimator_busy_threshold > 1.0)
        ctx->config.alpha.estimator_busy_threshold = 0.1;
    if(ctx->config.alpha.estimator_min_samples == 0)
        ctx->config.alpha.estimator_min_samples = 5;
    if(ctx->config.alpha.estimator_output_tolerance <= 0.0 ||
        ctx->config.alpha.estimator_output_tolerance >= 1.0)
        ctx->config.alpha.estimator_output_tolerance = 0.02;
    if(ctx->config.alpha.estimator_output_stable_windows == 0)
        ctx->config.alpha.estimator_output_stable_windows = 10;

    /* Splitting a block by alpha means part of it is combined here and part
     * is combined later, after a network that promises no order.  A function
     * whose answer depends on grouping or order would then give a different
     * result for every alpha, and a different one on each run at the same
     * alpha.  Refuse rather than produce numbers nobody could reproduce. */
    if((ctx->config.mode == TOP_MODE_REDUCE ||
        ctx->config.mode == TOP_MODE_DISTINCT) &&
        !top_config_reduce_fn_is_associative(
            ctx->config.dpu_mapper_aggr_config.reduce_fn)) {
        DOCA_LOG_ERR("dpu_mapper.reduce_fn must be order-independent "
            "(none, sum, max or min): alpha splits each block, so a "
            "last-wins or first-wins combine would make the result depend "
            "on alpha and not repeat between runs");
        return -1;
    }

    /* alpha=0 means the DPU computes nothing, so there is nothing to measure
     * a compute rate or a shrink ratio from, and the controller could never
     * acquire the environment it needs to raise alpha.  It would sit at zero
     * for the whole run while reporting itself as active. */
    if(cfg.active && ctx->config.alpha.fixed_value <= 0.0) {
        DOCA_LOG_ERR("alpha.mode=active needs a nonzero alpha.fixed_value to "
            "start from: at alpha=0 the DPU computes nothing, so neither the "
            "compute rate nor the output ratio can ever be measured");
        return -1;
    }

    /* After the defaults, and after the topology has given us the mapper and
     * reducer counts the capacity bound depends on. */
    if(ctx->config.trace.enable) top_alpha_estimators_init(ctx);
    return 0;
}

static int
top_load_topology(top_ctx_t *ctx)
{
    const topology_node_t *local_node;

    if(topology_load(&(ctx->topology), ctx->config.topology_path) < 0) {
        DOCA_LOG_ERR("Failed to load topology file %s",
            ctx->config.topology_path);
        return -1;
    }

    local_node = topology_get_local_node(ctx->topology);
    if(local_node == NULL) {
        DOCA_LOG_ERR("Topology %s has no local node",
            ctx->config.topology_path);
        return -1;
    }

    if(top_replace_owned_string(local_node->comch_dev_pci,
        &(ctx->config.comch.dev_pci_addr)) < 0 ||
        top_replace_owned_string(local_node->comch_rep_pci,
            &(ctx->config.comch.dev_rep_pci_addr)) < 0 ||
        top_replace_owned_string(local_node->dma_dev_pci,
            &(ctx->config.dma.dev_pci_addr)) < 0) {
        DOCA_LOG_ERR("Failed to apply local PCI addresses from topology");
        return -1;
    }

    if(topology_apply_rnet_config(ctx->topology,
        &(ctx->config.rnet)) < 0) {
        DOCA_LOG_ERR("Failed to apply topology to RNET config");
        return -1;
    }

    if(ctx->topology->num_nodes > 1) {
        unsigned int lcore_id;
        unsigned int rnet_lcore = RTE_MAX_LCORE;

        if(top_count_available_worker_lcores() < 2) {
            DOCA_LOG_ERR("Distributed runs need a worker lcore and a separate RNET lcore");
            return -1;
        }
        /* main.c launches workers in the same order, leaving the last lcore
         * unused. Resolve its CPU rather than assuming lcore IDs are CPUs.
         * pthreads otherwise inherit the scheduler's main-lcore affinity. */
        RTE_LCORE_FOREACH_WORKER(lcore_id) {
            rnet_lcore = lcore_id;
        }
        ctx->config.rnet.rnet_thread_cpu = rte_lcore_to_cpu_id(rnet_lcore);
        DOCA_LOG_INFO("RNET OOB/TX/CQ share CPU %d (reserved lcore %u); scheduler CPU %d",
            ctx->config.rnet.rnet_thread_cpu, rnet_lcore,
            rte_lcore_to_cpu_id(rte_get_main_lcore()));
    }

    ctx->eid = local_node->eid;
    ctx->sid = 0;
    ctx->num_mapper = (int)ctx->topology->num_mappers;
    ctx->num_reducer = (int)ctx->topology->num_reducers;

    if(top_validate_round_dimensions(ctx) < 0) {
        return -1;
    }
    if(top_normalize_rnet_config(ctx) < 0) {
        return -1;
    }

    DOCA_LOG_INFO("Topology loaded: local node=%d eid=%d mappers=%d reducers=%d",
        local_node->node_id, ctx->eid, ctx->num_mapper, ctx->num_reducer);
    return 0;
}

static int
top_validate_local_region_size(const char *name, size_t region_size,
    size_t block_size)
{
    if(block_size == 0 || region_size < block_size) {
        DOCA_LOG_ERR("%s size %zu is smaller than block_size %zu",
            name, region_size, block_size);
        return -1;
    }
    if(region_size % block_size != 0) {
        DOCA_LOG_ERR("%s size %zu is not a multiple of block_size %zu",
            name, region_size, block_size);
        return -1;
    }

    return 0;
}

static int
top_validate_remote_region_size(const char *name, size_t region_size,
    size_t block_size);

static int
top_validate_dma_limits(const top_ctx_t *ctx)
{
    size_t block_size;

    if(ctx == NULL) {
        return -1;
    }

    block_size = (size_t)ctx->config.block_size;
    if(ctx->dma_state.max_buf_size != 0 &&
        ctx->dma_state.max_buf_size != (size_t)-1 &&
        block_size > ctx->dma_state.max_buf_size) {
        DOCA_LOG_ERR("block_size %zu exceeds DMA max task size %zu",
            block_size, ctx->dma_state.max_buf_size);
        return -1;
    }

    return 0;
}

static doca_error_t
top_comch_init(top_ctx_t *ctx)
{
    struct doca_dev *cc_dev = NULL;
    struct doca_dev_rep *cc_dev_rep = NULL;
    doca_error_t result;

    result = cc_init_with_rep(&(ctx->cc_state), &cc_dev, &cc_dev_rep,
        ctx->config.comch.dev_pci_addr, ctx->config.comch.dev_rep_pci_addr,
        ctx->config.comch.server_name);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to initialize Comm Channel: %s",
            doca_error_get_descr(result));
        return result;
    }

    DOCA_LOG_INFO("Comm Channel initialized on %s/%s",
        ctx->config.comch.dev_pci_addr,
        ctx->config.comch.dev_rep_pci_addr);
    return DOCA_SUCCESS;
}

static doca_error_t
top_dma_init(top_ctx_t *ctx)
{
    doca_error_t result;

    result = dma_init(&(ctx->dma_state));
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to initialize DMA state: %s",
            doca_error_get_descr(result));
        return result;
    }

    result = dma_open_device(&(ctx->dma_state), ctx->config.dma.dev_pci_addr);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to open DMA device %s: %s",
            ctx->config.dma.dev_pci_addr, doca_error_get_descr(result));
        return result;
    }

    if(top_validate_dma_limits(ctx) < 0) {
        return DOCA_ERROR_INVALID_VALUE;
    }

    DOCA_LOG_INFO("DMA initialized on %s", ctx->config.dma.dev_pci_addr);
    return DOCA_SUCCESS;
}

static int
top_dpdk_init(top_ctx_t *ctx)
{
    char ring_name[64];

    ctx->dma_task_pool = rte_mempool_create("DMA_TASK_POOL", MAX_DMA_TASK,
        sizeof(struct dma_task_t), 0, 0, NULL, NULL, NULL, NULL,
        rte_socket_id(), 0);
    if(ctx->dma_task_pool == NULL) {
        DOCA_LOG_ERR("Failed to create DMA task pool");
        return -1;
    }

    ctx->dma_task_data_pool = rte_mempool_create("DMA_TASK_DATA_POOL",
        MAX_DMA_DATA, sizeof(struct dma_task_data_t), 0, 0, NULL, NULL,
        NULL, NULL, rte_socket_id(), 0);
    if(ctx->dma_task_data_pool == NULL) {
        DOCA_LOG_ERR("Failed to create DMA task data pool");
        return -1;
    }

    ctx->dma_ring = rte_ring_create("dma_ring", DMA_RING_SIZE,
        rte_socket_id(), RING_F_SC_DEQ);
    if(ctx->dma_ring == NULL) {
        DOCA_LOG_ERR("Failed to create dma_ring");
        return -1;
    }

    ctx->work_ring = rte_ring_create("work_ring", WORK_RING_SIZE,
        rte_socket_id(), RING_F_SP_ENQ);
    if(ctx->work_ring == NULL) {
        DOCA_LOG_ERR("Failed to create work_ring");
        return -1;
    }

    for(int i = 0; i < ctx->configured_worker_cnt; ++i) {
        memset(ring_name, 0, sizeof(ring_name));
        snprintf(ring_name, sizeof(ring_name), "read_aggr_ring_%d", i);
        ctx->read_aggr_ring[i] = rte_ring_create(ring_name,
            READ_ARRG_RING_SIZE, rte_socket_id(), RING_F_SC_DEQ);
        if(ctx->read_aggr_ring[i] == NULL) {
            DOCA_LOG_ERR("Failed to create read_aggr_ring[%d]", i);
            return -1;
        }
    }

    if(ctx->config.enable_spill_back) {
        ctx->spill_ring = rte_ring_create("spill_ring", MAX_WORK_TASK,
            rte_socket_id(), RING_F_SC_DEQ);
        if(ctx->spill_ring == NULL) {
            DOCA_LOG_ERR("Failed to create spill_ring");
            return -1;
        }
    }

    DOCA_LOG_INFO("DPDK control plane initialized for %d workers",
        ctx->configured_worker_cnt);
    return 0;
}

static int
top_local_region_mmap_init(top_ctx_t *ctx, void **addr_out,
    struct doca_mmap **mmap_out, mempool_t **pool_out,
    size_t region_size, const char *name)
{
    size_t block_size;
    doca_error_t result;

    block_size = (size_t)ctx->config.block_size;
    if(top_validate_local_region_size(name, region_size, block_size) < 0) {
        return -1;
    }

    *addr_out = malloc(region_size);
    if(*addr_out == NULL) {
        DOCA_LOG_ERR("Failed to allocate %s", name);
        return -1;
    }

    result = core_mmap_create_by_addr(*addr_out, region_size,
        ctx->dma_state.dev, DOCA_ACCESS_FLAG_LOCAL_READ_WRITE, mmap_out);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to create mmap for %s: %s",
            name, doca_error_get_descr(result));
        return -1;
    }

    *pool_out = mempool_create_by_addr(*addr_out, region_size, block_size);
    if(*pool_out == NULL) {
        DOCA_LOG_ERR("Failed to create mempool for %s", name);
        return -1;
    }

    return 0;
}

static int
top_local_memory_init(top_ctx_t *ctx)
{
    size_t block_size;

    block_size = (size_t)ctx->config.block_size;
    ctx->max_kv_per_block = (block_size - sizeof(struct block_metadata_t)) /
        sizeof(kv_pair_t);
    ctx->max_write_task_size = block_size;

    if(top_local_region_mmap_init(ctx, &(ctx->local_write_buf),
        &(ctx->local_write_buf_mmap), &(ctx->local_write_buf_mempool),
        LOCAL_WRITE_BUF_SIZE, "local_write_buf") < 0 ||
        top_local_region_mmap_init(ctx, &(ctx->local_wait_buf),
            &(ctx->local_wait_buf_mmap), &(ctx->local_wait_buf_mempool),
            LOCAL_WAIT_BUF_SIZE, "local_wait_buf") < 0) {
        return -1;
    }

    if(ctx->config.enable_spill_back &&
        top_local_region_mmap_init(ctx, &(ctx->local_spill_buf),
            &(ctx->local_spill_buf_mmap), &(ctx->local_spill_buf_mempool),
            LOCAL_SPILL_BUF_SIZE, "local_spill_buf") < 0) {
        return -1;
    }

    memset(ctx->host_msg_free_buf, 0, sizeof(ctx->host_msg_free_buf));
    ctx->host_msg_free = (struct msg_free_t *)ctx->host_msg_free_buf;
    ctx->host_msg_free->type = MSG_TYPE_FREE;
    ctx->host_msg_free->addr_num = 0;
    ctx->host_msg_free_addrs = (void **)(ctx->host_msg_free + 1);

    memset(ctx->host_msg_wait_batch_buf, 0,
        sizeof(ctx->host_msg_wait_batch_buf));
    ctx->host_msg_wait_batch =
        (struct msg_wait_batch_t *)ctx->host_msg_wait_batch_buf;
    ctx->host_msg_wait_batch->type = MSG_TYPE_WAIT_BATCH;
    ctx->host_msg_wait_batch->num_task = 0;
    ctx->host_msg_waits =
        (struct msg_wait_t *)(ctx->host_msg_wait_batch + 1);

    if(sem_init(&(ctx->worker_all_started), 0, 0) != 0) {
        DOCA_LOG_ERR("Failed to initialize worker start semaphore");
        return -1;
    }
    ctx->worker_all_started_initialized = true;

    DOCA_LOG_INFO("Local memory initialized (block_size=%zu)", block_size);
    return 0;
}

static void
top_reset_block_counters(top_ctx_t *ctx)
{
    for(int i = 0; i < 2 * MAX_MAPPER_PER_WORKER; ++i) {
        for(int j = 0; j < 2 * MAX_REDUCER_PER_WORKER; ++j) {
            block_counter_recv_init(&(ctx->write_recv_counter[i][j]));
            block_counter_recv_init(&(ctx->read_recv_counter[i][j]));
            block_counter_send_init(&(ctx->write_send_counter[i][j]));
        }
    }

    for(int j = 0; j < 2 * MAX_REDUCER_PER_WORKER; ++j) {
        block_counter_send_init(&(ctx->wait_send_counter[j]));
        ctx->read_completed_flows[j] = 0;
    }
}

static void
top_destroy_round_structures(top_ctx_t *ctx)
{
    if(ctx->spill_forward != NULL) {
        spill_forward_destroy(ctx->spill_forward);
        ctx->spill_forward = NULL;
    }

    aggregator_array_destroy(&(ctx->write_aggregator));
    aggregator_array_destroy(&(ctx->read_aggregator));
    top_membership_destroy(&ctx->build);
    for(int i = 0; i < MAX_WORKER_LCORE; ++i)
        top_topk_array_destroy(&ctx->query_write_topk[i], ctx->query_topk_reducers);
    top_topk_array_destroy(&ctx->query_read_topk, ctx->query_topk_reducers);
    ctx->query_topk_reducers = 0;
    sorter_array_destroy(&(ctx->read_sorter));
}

static int
top_round_control_init(top_ctx_t *ctx)
{
    aggregator_array_config_t mapper_cfg;
    aggregator_array_config_t reducer_cfg;

    if(top_validate_round_dimensions(ctx) < 0) {
        return -1;
    }

    ctx->configured_worker_cnt = top_effective_worker_cnt(ctx);
    ctx->worker_cnt = ctx->configured_worker_cnt;

    top_reset_block_counters(ctx);
    top_destroy_round_structures(ctx);

    switch(ctx->config.mode) {
    case TOP_MODE_REDUCE:
    case TOP_MODE_DISTINCT:
    case TOP_MODE_FILTER:
    case TOP_MODE_TOPK:
    case TOP_MODE_SKYLINE:
    case TOP_MODE_SEMIJOIN:
        ctx->spill_forward = spill_forward_create(ctx->sid, ctx->num_mapper,
            ctx->num_reducer, (size_t)ctx->config.block_size,
            &(ctx->write_send_counter[0][0]));
        if(ctx->spill_forward == NULL) {
            DOCA_LOG_ERR("Failed to create spill_forward");
            return -1;
        }

        if(ctx->config.mode == TOP_MODE_SEMIJOIN && top_membership_load(&ctx->build,
            ctx->config.query.build_path, ctx->config.query.build_digest,
            ctx->config.query.build_budget_bytes, ctx->config.query.bloom_bytes,
            ctx->config.query.bloom_hashes)) {
            DOCA_LOG_ERR("Invalid or oversized semijoin build snapshot"); return -1;
        }
        if(ctx->config.mode == TOP_MODE_TOPK && ctx->config.query.k <= ctx->config.query.partial_pairs) {
            ctx->query_topk_reducers = (size_t)ctx->num_reducer;
            for(int i = 0; i < ctx->worker_cnt; ++i) {
                ctx->query_write_topk[i] = calloc(ctx->query_topk_reducers, sizeof(top_topk_t));
                if(!ctx->query_write_topk[i]) return -1;
            }
            if(ctx->config.query.receiver_compute) {
                ctx->query_read_topk = calloc(ctx->query_topk_reducers, sizeof(top_topk_t));
                if(!ctx->query_read_topk) return -1;
            }
        }
        if(ctx->config.mode == TOP_MODE_FILTER || top_query_mode(ctx->config.mode)) break;

        mapper_cfg = ctx->config.dpu_mapper_aggr_config;
        mapper_cfg.op_mode = (ctx->config.mode == TOP_MODE_DISTINCT) ?
            AGGR_OP_DISTINCT : AGGR_OP_REDUCE;
        if(ctx->config.mode == TOP_MODE_REDUCE && mapper_cfg.reduce_fn == NULL) {
            mapper_cfg.reduce_fn = top_config_reduce_fn_from_name("sum");
        }
        mapper_cfg.nrows = ctx->num_mapper;
        mapper_cfg.ncols = ctx->num_reducer;
        ctx->write_aggregator = aggregator_array_init(&mapper_cfg);
        if(ctx->write_aggregator == NULL) {
            DOCA_LOG_ERR("Failed to create mapper aggregator array");
            return -1;
        }

        reducer_cfg = ctx->config.dpu_reducer_aggr_config;
        reducer_cfg.op_mode = mapper_cfg.op_mode;
        if(ctx->config.mode == TOP_MODE_REDUCE && reducer_cfg.reduce_fn == NULL) {
            reducer_cfg.reduce_fn = mapper_cfg.reduce_fn;
        }
        reducer_cfg.nrows = 1;
        reducer_cfg.ncols = ctx->num_reducer;
        ctx->read_aggregator = aggregator_array_init(&reducer_cfg);
        if(ctx->read_aggregator == NULL) {
            DOCA_LOG_ERR("Failed to create reducer aggregator array");
            return -1;
        }
        break;
    case TOP_MODE_SORT:
        ctx->read_sorter = sorter_array_init(ctx->num_reducer);
        if(ctx->read_sorter == NULL) {
            DOCA_LOG_ERR("Failed to create reducer sorter array");
            return -1;
        }
        break;
    case TOP_MODE_BYPASS:
        break;
    default:
        DOCA_LOG_ERR("Unsupported TOP mode %d", ctx->config.mode);
        return -1;
    }

    DOCA_LOG_INFO("Local control initialized for sid=%d mode=%d",
        ctx->sid, ctx->config.mode);
    return 0;
}

static doca_error_t
top_comch_listen(top_ctx_t *ctx)
{
    doca_error_t result;

    result = cc_server_listen(&(ctx->cc_state), &(ctx->cc_peer));
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to connect with host: %s",
            doca_error_get_descr(result));
        return result;
    }

    DOCA_LOG_INFO("Host Comch connection established");
    return DOCA_SUCCESS;
}

static doca_error_t
top_handle_round_init_msg(top_ctx_t *ctx, const struct msg_init_t *msg_init,
    size_t msg_len)
{
    if(ctx == NULL || msg_init == NULL) {
        return DOCA_ERROR_INVALID_VALUE;
    }

    bool filter_mode = ctx->config.mode == TOP_MODE_FILTER;
    bool query_mode = top_query_mode(ctx->config.mode);
    size_t expected_size = query_mode ? sizeof(struct msg_init_query_t) : filter_mode ? sizeof(struct msg_init_filter_t) : sizeof(*msg_init);
    int expected_type = query_mode ? MSG_TYPE_INIT_QUERY : filter_mode ? MSG_TYPE_INIT_FILTER : MSG_TYPE_INIT;
    if(msg_len != expected_size || msg_init->type != expected_type) {
        DOCA_LOG_ERR("Expected initialization type=%d (%zu bytes), received type=%d len=%zu",
            expected_type, expected_size, msg_init->type, msg_len);
        return DOCA_ERROR_UNEXPECTED;
    }

    if(query_mode) {
        const struct msg_init_query_t *q = (const struct msg_init_query_t *)msg_init;
        const top_query_config_t *cfg = &ctx->config.query;
        const char *digest = ctx->config.mode == TOP_MODE_SEMIJOIN ? cfg->build_digest : "";
        if(q->version != 1 || q->mode != (unsigned)ctx->config.mode || q->k != cfg->k ||
           q->partial_pairs != cfg->partial_pairs || q->run_pairs != cfg->run_pairs ||
           q->build_budget_bytes != cfg->build_budget_bytes || q->bloom_bytes != cfg->bloom_bytes ||
           q->bloom_hashes != cfg->bloom_hashes || q->build_digest[64] || strcmp(q->build_digest, digest)) {
            DOCA_LOG_ERR("Host/DPU query descriptors disagree"); return DOCA_ERROR_INVALID_VALUE;
        }
    }
    if(filter_mode) {
        const struct msg_init_filter_t *descriptor = (const struct msg_init_filter_t *)msg_init;
        if(descriptor->version != 1 || descriptor->field != (int32_t)ctx->config.filter.field ||
            descriptor->min != ctx->config.filter.min || descriptor->max != ctx->config.filter.max) {
            DOCA_LOG_ERR("Host/DPU filter descriptors disagree");
            return DOCA_ERROR_INVALID_VALUE;
        }
    }
    if(msg_init->sid < 0 || msg_init->eid < 0 ||
        msg_init->num_mapper <= 0 || msg_init->num_reducer <= 0) {
        DOCA_LOG_ERR("MSG_INIT contains invalid values: eid=%d sid=%d mappers=%d reducers=%d",
            msg_init->eid, msg_init->sid, msg_init->num_mapper,
            msg_init->num_reducer);
        return DOCA_ERROR_INVALID_VALUE;
    }

    if(ctx->topology == NULL) {
        DOCA_LOG_ERR("Topology must be loaded before MSG_INIT");
        return DOCA_ERROR_INVALID_VALUE;
    }

    if(msg_init->eid != ctx->eid) {
        DOCA_LOG_ERR("MSG_INIT eid=%d mismatches topology eid=%d",
            msg_init->eid, ctx->eid);
        return DOCA_ERROR_INVALID_VALUE;
    }

    if(msg_init->num_mapper != ctx->num_mapper ||
        msg_init->num_reducer != ctx->num_reducer) {
        DOCA_LOG_ERR(
            "MSG_INIT mapper/reducer counts (%d, %d) mismatch topology (%d, %d)",
            msg_init->num_mapper, msg_init->num_reducer,
            ctx->num_mapper, ctx->num_reducer);
        return DOCA_ERROR_INVALID_VALUE;
    }

    /* Both sides cut blocks to this size and derive max_kv_per_block from it.
     * Disagreeing means the two ends are using different block formats, which
     * shows up either as every block being rejected or, if the host's is the
     * smaller, as nothing visible at all. */
    if(msg_init->block_size != ctx->config.block_size) {
        DOCA_LOG_ERR("MSG_INIT block_size %llu does not match the DPU's %" PRIu64,
            (unsigned long long)msg_init->block_size, ctx->config.block_size);
        return DOCA_ERROR_INVALID_VALUE;
    }

    ctx->sid = msg_init->sid;
    ctx->spilled_total_cnt = 0;
    ctx->spilled_current_cnt = 0;

    if(top_round_control_init(ctx) < 0) {
        return DOCA_ERROR_NO_MEMORY;
    }

    DOCA_LOG_INFO("MSG_INIT accepted: eid=%d sid=%d mappers=%d reducers=%d",
        ctx->eid, ctx->sid, ctx->num_mapper, ctx->num_reducer);
    return DOCA_SUCCESS;
}

static const char *
top_mmap_region_name(int region)
{
    switch(region) {
    case MSG_MMAP_REGION_WRITE:
        return "host write";
    case MSG_MMAP_REGION_READ:
        return "host read";
    case MSG_MMAP_REGION_SPILL:
        return "host spill";
    default:
        return "unknown";
    }
}

static doca_error_t
top_install_host_write_mmap(top_ctx_t *ctx, struct doca_mmap *mmap)
{
    void *write_base;
    size_t write_size;
    doca_error_t result;

    if(ctx == NULL || mmap == NULL) {
        return DOCA_ERROR_INVALID_VALUE;
    }

    if(ctx->write_data_mmap != NULL) {
        DOCA_LOG_ERR("Duplicate host write mmap export");
        return DOCA_ERROR_INVALID_VALUE;
    }

    result = doca_mmap_get_memrange(mmap, &write_base, &write_size);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to query host write mmap range: %s",
            doca_error_get_descr(result));
        return result;
    }
    if(top_validate_remote_region_size("host write mmap",
        write_size, (size_t)ctx->config.block_size) < 0 ||
        top_remote_region_valid(write_base, write_size, (size_t)ctx->config.block_size) == 0) {
        return DOCA_ERROR_INVALID_VALUE;
    }

    ctx->write_data_mmap = mmap;
    return DOCA_SUCCESS;
}

static doca_error_t
top_install_host_read_mmap(top_ctx_t *ctx, struct doca_mmap *mmap)
{
    void *remote_addr;
    size_t remote_size;
    mempool_t *remote_pool;
    doca_error_t result;

    if(ctx == NULL || mmap == NULL) {
        return DOCA_ERROR_INVALID_VALUE;
    }

    if(ctx->read_data_mmap != NULL || ctx->remote_read_data_mempool != NULL) {
        DOCA_LOG_ERR("Duplicate host read mmap export");
        return DOCA_ERROR_INVALID_VALUE;
    }

    result = doca_mmap_get_memrange(mmap, &remote_addr, &remote_size);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to query host read mmap range: %s",
            doca_error_get_descr(result));
        return result;
    }
    if(top_validate_remote_region_size("host read mmap", remote_size,
        (size_t)ctx->config.block_size) < 0 ||
        top_remote_region_valid(remote_addr, remote_size, (size_t)ctx->config.block_size) == 0) {
        return DOCA_ERROR_INVALID_VALUE;
    }

    remote_pool = mempool_remote_create_by_addr(remote_addr, remote_size,
        (size_t)ctx->config.block_size);
    if(remote_pool == NULL) {
        DOCA_LOG_ERR("Failed to create host read remote mempool");
        return DOCA_ERROR_NO_MEMORY;
    }

    ctx->read_data_mmap = mmap;
    ctx->remote_read_data = remote_addr;
    ctx->remote_read_data_size = remote_size;
    ctx->remote_read_data_mempool = remote_pool;
    return DOCA_SUCCESS;
}

static doca_error_t
top_install_host_spill_mmap(top_ctx_t *ctx, struct doca_mmap *mmap)
{
    void *remote_addr;
    size_t remote_size;
    mempool_t *remote_pool;
    doca_error_t result;

    if(ctx == NULL || mmap == NULL) {
        return DOCA_ERROR_INVALID_VALUE;
    }

    if(!ctx->config.enable_spill_back) {
        DOCA_LOG_ERR("Host spill mmap export is invalid when spill_back is disabled");
        return DOCA_ERROR_INVALID_VALUE;
    }
    if(ctx->spill_data_mmap != NULL || ctx->remote_spill_data_mempool != NULL) {
        DOCA_LOG_ERR("Duplicate host spill mmap export");
        return DOCA_ERROR_INVALID_VALUE;
    }

    result = doca_mmap_get_memrange(mmap, &remote_addr, &remote_size);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to query host spill mmap range: %s",
            doca_error_get_descr(result));
        return result;
    }
    if(top_validate_remote_region_size("host spill mmap", remote_size,
        (size_t)ctx->config.block_size) < 0 ||
        top_remote_region_valid(remote_addr, remote_size, (size_t)ctx->config.block_size) == 0) {
        return DOCA_ERROR_INVALID_VALUE;
    }

    remote_pool = mempool_remote_create_by_addr(remote_addr, remote_size,
        (size_t)ctx->config.block_size);
    if(remote_pool == NULL) {
        DOCA_LOG_ERR("Failed to create host spill remote mempool");
        return DOCA_ERROR_NO_MEMORY;
    }

    ctx->spill_entries = calloc(remote_size / (size_t)ctx->config.block_size,
                                sizeof(*ctx->spill_entries));
    if(ctx->spill_entries == NULL) {
        mempool_remote_destroy(remote_pool);
        return DOCA_ERROR_NO_MEMORY;
    }

    ctx->spill_data_mmap = mmap;
    ctx->remote_spill_data = remote_addr;
    ctx->remote_spill_data_size = remote_size;
    ctx->remote_spill_data_mempool = remote_pool;
    return DOCA_SUCCESS;
}

static int
top_validate_remote_region_size(const char *name, size_t region_size,
    size_t block_size)
{
    if(block_size == 0 || region_size < block_size) {
        DOCA_LOG_ERR("%s size %zu is smaller than block_size %zu",
            name, region_size, block_size);
        return -1;
    }
    if(region_size % block_size != 0) {
        DOCA_LOG_ERR("%s size %zu is not a multiple of block_size %zu",
            name, region_size, block_size);
        return -1;
    }

    return 0;
}

static doca_error_t
top_handle_mmap_export_msg(top_ctx_t *ctx, const struct msg_mmap_export_t *msg,
    size_t msg_len, bool *got_write, bool *got_read, bool *got_spill)
{
    struct doca_mmap *mmap;
    size_t header_len;
    size_t payload_len;
    doca_error_t result;

    if(ctx == NULL || msg == NULL || got_write == NULL ||
        got_read == NULL || got_spill == NULL) {
        return DOCA_ERROR_INVALID_VALUE;
    }

    header_len = offsetof(struct msg_mmap_export_t, payload);
    if(msg_len < header_len || msg->type != MSG_TYPE_MMAP_EXPORT) {
        DOCA_LOG_ERR("Invalid MSG_MMAP_EXPORT header len=%zu type=%d",
            msg_len, msg->type);
        return DOCA_ERROR_UNEXPECTED;
    }

    payload_len = msg_len - header_len;
    if(payload_len == 0 || msg->payload_len != payload_len) {
        DOCA_LOG_ERR("Invalid %s export payload len=%u actual=%zu",
            top_mmap_region_name(msg->region), msg->payload_len, payload_len);
        return DOCA_ERROR_UNEXPECTED;
    }

    result = doca_mmap_create_from_export(NULL, msg->payload, payload_len,
        ctx->dma_state.dev, &mmap);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to create %s mmap from export: %s",
            top_mmap_region_name(msg->region), doca_error_get_descr(result));
        return result;
    }

    switch(msg->region) {
    case MSG_MMAP_REGION_WRITE:
        if(*got_write) {
            DOCA_LOG_ERR("Duplicate host write mmap export");
            doca_mmap_destroy(mmap);
            return DOCA_ERROR_INVALID_VALUE;
        }
        result = top_install_host_write_mmap(ctx, mmap);
        if(result == DOCA_SUCCESS) {
            *got_write = true;
        } else {
            doca_mmap_destroy(mmap);
        }
        return result;
    case MSG_MMAP_REGION_READ:
        if(*got_read) {
            DOCA_LOG_ERR("Duplicate host read mmap export");
            doca_mmap_destroy(mmap);
            return DOCA_ERROR_INVALID_VALUE;
        }
        result = top_install_host_read_mmap(ctx, mmap);
        if(result == DOCA_SUCCESS) {
            *got_read = true;
        } else {
            doca_mmap_destroy(mmap);
        }
        return result;
    case MSG_MMAP_REGION_SPILL:
        if(*got_spill) {
            DOCA_LOG_ERR("Duplicate host spill mmap export");
            doca_mmap_destroy(mmap);
            return DOCA_ERROR_INVALID_VALUE;
        }
        result = top_install_host_spill_mmap(ctx, mmap);
        if(result == DOCA_SUCCESS) {
            *got_spill = true;
        } else {
            doca_mmap_destroy(mmap);
        }
        return result;
    default:
        DOCA_LOG_ERR("Unknown mmap export region %d", msg->region);
        doca_mmap_destroy(mmap);
        return DOCA_ERROR_INVALID_VALUE;
    }
}

static doca_error_t
top_host_handshake(top_ctx_t *ctx)
{
    uint8_t msg_buf[CC_MAX_MSG_SIZE];
    size_t msg_len;
    const int *msg_type;
    bool got_init;
    bool got_write;
    bool got_read;
    bool got_spill;
    doca_error_t result;

    if(ctx == NULL) {
        return DOCA_ERROR_INVALID_VALUE;
    }

    got_init = false;
    got_write = false;
    got_read = false;
    got_spill = !ctx->config.enable_spill_back;

    while(!(got_init && got_write && got_read && got_spill)) {
        msg_len = sizeof(msg_buf);
        result = cc_recv_msg(&(ctx->cc_state), msg_buf, &msg_len,
            &(ctx->cc_peer));
        if(result == DOCA_ERROR_AGAIN) {
            continue;
        }
        if(result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to receive host startup handshake: %s",
                doca_error_get_descr(result));
            return result;
        }
        if(msg_len < sizeof(int)) {
            DOCA_LOG_ERR("Host startup message too short: %zu", msg_len);
            return DOCA_ERROR_UNEXPECTED;
        }

        msg_type = (const int *)msg_buf;
        switch(*msg_type) {
        case MSG_TYPE_INIT:
        case MSG_TYPE_INIT_FILTER:
        case MSG_TYPE_INIT_QUERY:
            if(got_init) {
                DOCA_LOG_ERR("Duplicate MSG_INIT received during startup");
                return DOCA_ERROR_INVALID_VALUE;
            }
            result = top_handle_round_init_msg(ctx,
                (const struct msg_init_t *)msg_buf, msg_len);
            if(result != DOCA_SUCCESS) {
                return result;
            }
            got_init = true;
            break;
        case MSG_TYPE_MMAP_EXPORT:
            result = top_handle_mmap_export_msg(ctx,
                (const struct msg_mmap_export_t *)msg_buf, msg_len,
                &got_write, &got_read, &got_spill);
            if(result != DOCA_SUCCESS) {
                return result;
            }
            break;
        default:
            DOCA_LOG_ERR("Unexpected host startup message type %d",
                *msg_type);
            return DOCA_ERROR_UNEXPECTED;
        }
    }

    DOCA_LOG_INFO("Host startup handshake complete");
    return DOCA_SUCCESS;
}

static int
top_enqueue_remote_block(top_ctx_t *ctx,
    const struct block_metadata_t *incoming)
{
    struct block_metadata_t *block_copy;
    int ring_id;
    int route_count;

    route_count = top_worker_route_count(ctx);
    if(route_count <= 0) {
        return -1;
    }

    ring_id = incoming->rid % route_count;
    if(ring_id < 0 || ring_id >= MAX_WORKER_LCORE ||
        ctx->read_aggr_ring[ring_id] == NULL) {
        return -1;
    }

    block_copy = top_heap_copy_block(ctx, incoming);
    if(block_copy == NULL) {
        ctx->force_quit = true;
        return -1;
    }

    if(rte_ring_enqueue(ctx->read_aggr_ring[ring_id], block_copy) != 0) {
        free(block_copy);
        ctx->force_quit = true;
        return -1;
    }

    return 0;
}

/*
 * RNET receive callback: invoked from RNET's completion thread when a
 * remote mapper pushes a shuffle block to us.
 */
static void
on_rnet_recv(int mid, int rid, int bid,
             const void *payload, size_t payload_len,
             uint32_t flags, const char *src_ip)
{
    const struct block_metadata_t *block_meta;
    size_t total_size;
    top_ctx_t *ctx;
    int ret;

    (void)flags;
    (void)src_ip;


    ctx = g_rnet_ctx;
    if(ctx == NULL || payload == NULL) {
        return;
    }

    if(ctx->num_reducer <= 0 ||
        top_worker_route_count(ctx) <= 0) {
        DOCA_LOG_ERR("RNET recv arrived before runtime was fully initialized");
        return;
    }

    if(payload_len < sizeof(*block_meta)) {
        DOCA_LOG_ERR("RNET recv payload too small: %zu", payload_len);
        return;
    }

    block_meta = (const struct block_metadata_t *)payload;
    total_size = top_block_total_size(block_meta);
    if(total_size != payload_len) {
        DOCA_LOG_ERR("RNET recv size mismatch mid=%d rid=%d bid=%d payload=%zu block_total=%zu",
            mid, rid, bid, payload_len, total_size);
        return;
    }
    if(total_size > (size_t)ctx->config.block_size) {
        DOCA_LOG_ERR("RNET recv block too large: %zu > %" PRIu64,
            total_size, ctx->config.block_size);
        return;
    }
    if(block_meta->mid != mid || block_meta->rid != rid || block_meta->bid != bid) {
        DOCA_LOG_ERR("RNET recv metadata mismatch cb=(%d,%d,%d) payload=(%d,%d,%d)",
            mid, rid, bid, block_meta->mid, block_meta->rid, block_meta->bid);
        return;
    }
    if(block_meta->sid != ctx->sid) {
        DOCA_LOG_ERR("RNET recv sid mismatch cb=(%d,%d,%d) sid=%d local_sid=%d",
            mid, rid, bid, block_meta->sid, ctx->sid);
        return;
    }

    top_analysis_log_block_event(ctx, "rnet_recv", block_meta);

    ret = top_enqueue_remote_block(ctx, block_meta);
    if(ret < 0) {
        DOCA_LOG_ERR("Failed to route RNET recv block sid=%d mid=%d rid=%d bid=%d",
            block_meta->sid, block_meta->mid, block_meta->rid,
            block_meta->bid);
    }
}

/*
 * RNET push completion callback: called when the remote side has consumed
 * the block and returned the slot credit.
 */
void
top_mapper_rnet_push_cb(int status, void *ctx)
{
    (void)ctx;

    if(status != 0) {
        DOCA_LOG_ERR("RNET push completion failed with status %d", status);
    }
}

int
top_start_rnet(top_ctx_t *ctx)
{
    int ret;
    const char *dev_name;

    g_rnet_ctx = ctx;

    dev_name = (ctx->config.rnet.dev_name != NULL &&
        ctx->config.rnet.dev_name[0] != '\0') ?
        ctx->config.rnet.dev_name : "auto";

    DOCA_LOG_INFO("Starting RNET local_ip=%s oob_port=%u dev=%s rdma_port=%u gid_index=%d "
        "thread_cpu=%d send_pool=%u recv_slots=%u credits=%u sq=%u rq=%u pending=%u",
        (ctx->config.rnet.local_ip != NULL) ? ctx->config.rnet.local_ip : "(null)",
        ctx->config.rnet.oob_listen_port,
        dev_name,
        ctx->config.rnet.port_num,
        ctx->config.rnet.gid_index,
        ctx->config.rnet.rnet_thread_cpu,
        ctx->config.rnet.send_pool_blocks,
        ctx->config.rnet.recv_slots_per_peer,
        ctx->config.rnet.initial_credits,
        ctx->config.rnet.send_queue_depth,
        ctx->config.rnet.recv_queue_depth,
        ctx->config.rnet.max_pending_per_peer);

    ctx->config.rnet.disable_monitoring = !ctx->config.trace.enable;
    ctx->config.rnet.monitor_payload_prefix_bytes = sizeof(struct block_metadata_t);
    ret = rnet_init(&(ctx->config.rnet));
    if(ret != 0) {
        DOCA_LOG_ERR("Failed to initialize RNET: %d", ret);
        return -1;
    }

    /* Register callback AFTER rnet_init, which zeroes g_rnet via memset */
    rnet_set_recv_callback(on_rnet_recv);

    if(topology_register_rnet_peers(ctx->topology) < 0) {
        DOCA_LOG_ERR("Failed to register RNET peers from topology");
        rnet_shutdown();
        return -1;
    }

    ret = rnet_start();
    if(ret != 0) {
        DOCA_LOG_ERR("Failed to start RNET: %d", ret);
        rnet_shutdown();
        return -1;
    }

    ctx->rnet_ready = true;
    DOCA_LOG_INFO("RNET started on %s:%u",
        ctx->config.rnet.local_ip, ctx->config.rnet.oob_listen_port);
    return 0;
}

int
top_bootstrap(top_ctx_t *ctx, int *argc, char ***argv)
{
    int ret;

    if(ctx == NULL || argc == NULL || argv == NULL || *argv == NULL) {
        return -1;
    }

    ret = rte_eal_init(*argc, *argv);
    if(ret < 0) {
        return -1;
    }

    *argc -= ret;
    *argv += ret;

    if(top_register_signal_handlers(ctx) < 0) {
        rte_eal_cleanup();
        return -1;
    }

    ctx->force_quit = 0;
    return 0;
}

int
top_init(top_ctx_t *ctx)
{
    doca_error_t result;

    if(ctx == NULL) {
        return -1;
    }

    if(top_validate_base_config(ctx) < 0) {
        return -1;
    }

    top_prepare_runtime_state(ctx);

    if(top_log_backend_init() < 0) {
        return -1;
    }

    if(top_load_topology(ctx) < 0) {
        return -1;
    }
    if(top_alpha_controller_init(ctx) < 0) {
        return -1;
    }
    ctx->configured_worker_cnt = top_effective_worker_cnt(ctx);
    ctx->worker_cnt = ctx->configured_worker_cnt;

    if(top_dpdk_init(ctx) < 0) {
        return -1;
    }

    result = top_comch_init(ctx);
    if(result != DOCA_SUCCESS) {
        return -1;
    }

    result = top_dma_init(ctx);
    if(result != DOCA_SUCCESS) {
        return -1;
    }

    if(top_local_memory_init(ctx) < 0) {
        return -1;
    }

    if(top_round_control_init(ctx) < 0) {
        return -1;
    }

    result = top_comch_listen(ctx);
    if(result != DOCA_SUCCESS) {
        return -1;
    }

    result = top_host_handshake(ctx);
    if(result != DOCA_SUCCESS) {
        return -1;
    }

    DOCA_LOG_INFO("TOP init finished: read=%zu spill=%zu",
        ctx->remote_read_data_size, ctx->remote_spill_data_size);
    return 0;
}
