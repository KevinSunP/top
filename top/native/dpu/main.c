#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <rte_eal.h>
#include <rte_lcore.h>

#include <doca_log.h>

#include <top_ctx.h>
#include <analysis/trace.h>
#include <configure/top_config_parser.h>
#include <initialize/top_init.h>
#include <scheduler/top_scheduler.h>
#include <worker/worker_bypass.h>
#include <worker/worker_reduce_distinct.h>
#include <worker/worker_sort.h>

DOCA_LOG_REGISTER(TOP_MAIN)

static void
top_print_usage(void)
{
    fprintf(stderr,
        "Usage: top_dpu [DPDK EAL args] -- <config_file> "
        "[--set <key>=<value>]...\n");
}

/*
 * Apply every --set that follows the config file path.  An unknown key or a
 * bad value aborts the run: an override that silently did nothing would
 * misattribute every measurement taken afterwards.
 */
static int
top_apply_cli_overrides(top_ctx_t *ctx, int argc, char **argv)
{
    unsigned int index = 0;

    for(int i = 2; i < argc; ++i) {
        if(strcmp(argv[i], "--set") != 0) {
            fprintf(stderr, "top_dpu: unexpected argument '%s'\n", argv[i]);
            return -1;
        }
        if(i + 1 >= argc) {
            fprintf(stderr, "top_dpu: --set needs a <key>=<value>\n");
            return -1;
        }
        ++index;
        if(top_config_apply_override(&(ctx->config), argv[++i], index) < 0) {
            return -1;
        }
    }
    return 0;
}

/*
 * Release all resources that were initialised by top_init() and local_init().
 * Every individual destroy call is NULL-safe, so this is safe to call even
 * if top_init() returned an error partway through.
 */
static void
top_destroy_resources(top_ctx_t *ctx)
{
    int i, j;

    DOCA_LOG_INFO("Destroying TOP resources");
    if(ctx->rnet_ready) {
        rnet_shutdown();
        ctx->rnet_ready = false;
    }

    cc_destroy(&ctx->cc_state, ctx->cc_peer);

    if(ctx->topology != NULL) {
        topology_destroy(&ctx->topology);
    }

    if(ctx->spill_forward != NULL) {
        spill_forward_destroy(ctx->spill_forward);
        ctx->spill_forward = NULL;
    }
    aggregator_array_destroy(&ctx->write_aggregator);
    aggregator_array_destroy(&ctx->read_aggregator);
    top_membership_destroy(&ctx->build);
    for(int worker = 0; worker < MAX_WORKER_LCORE; ++worker)
        top_topk_array_destroy(&ctx->query_write_topk[worker], ctx->query_topk_reducers);
    top_topk_array_destroy(&ctx->query_read_topk, ctx->query_topk_reducers);
    sorter_array_destroy(&ctx->read_sorter);

    if(ctx->local_write_buf_mmap != NULL) {
        doca_mmap_destroy(ctx->local_write_buf_mmap);
    }
    if(ctx->local_wait_buf_mmap != NULL) {
        doca_mmap_destroy(ctx->local_wait_buf_mmap);
    }
    if(ctx->config.enable_spill_back && ctx->local_spill_buf_mmap != NULL) {
        doca_mmap_destroy(ctx->local_spill_buf_mmap);
    }
    if(ctx->write_data_mmap != NULL) {
        doca_mmap_destroy(ctx->write_data_mmap);
    }
    if(ctx->read_data_mmap != NULL) {
        doca_mmap_destroy(ctx->read_data_mmap);
    }
    if(ctx->config.enable_spill_back && ctx->spill_data_mmap != NULL) {
        doca_mmap_destroy(ctx->spill_data_mmap);
    }

    if(ctx->remote_read_data_mempool != NULL) {
        mempool_remote_destroy(ctx->remote_read_data_mempool);
    }
    if(ctx->config.enable_spill_back && ctx->remote_spill_data_mempool != NULL) {
        mempool_remote_destroy(ctx->remote_spill_data_mempool);
    }
    mempool_destroy(ctx->local_write_buf_mempool);
    mempool_destroy(ctx->local_wait_buf_mempool);
    if(ctx->config.enable_spill_back) {
        mempool_destroy(ctx->local_spill_buf_mempool);
    }

    free(ctx->local_write_buf);
    free(ctx->local_wait_buf);
    if(ctx->config.enable_spill_back) {
        free(ctx->local_spill_buf);
    }

    for(i = 0; i < 2 * MAX_MAPPER_PER_WORKER; ++i) {
        for(j = 0; j < 2 * MAX_REDUCER_PER_WORKER; ++j) {
            block_counter_recv_destroy(&ctx->write_recv_counter[i][j]);
            block_counter_recv_destroy(&ctx->read_recv_counter[i][j]);
            block_counter_send_destroy(&ctx->write_send_counter[i][j]);
        }
    }
    for(j = 0; j < 2 * MAX_REDUCER_PER_WORKER; ++j) {
        block_counter_send_destroy(&ctx->wait_send_counter[j]);
    }

    if(ctx->worker_all_started_initialized) {
        sem_destroy(&ctx->worker_all_started);
        ctx->worker_all_started_initialized = false;
    }

    if(ctx->spill_ring != NULL) {
        rte_ring_free(ctx->spill_ring);
    }
    free(ctx->spill_entries);
    for(i = 0; i < MAX_WORKER_LCORE; ++i) {
        if(ctx->read_aggr_ring[i] != NULL) {
            rte_ring_free(ctx->read_aggr_ring[i]);
        }
    }
    if(ctx->work_ring != NULL) {
        rte_ring_free(ctx->work_ring);
    }
    if(ctx->dma_ring != NULL) {
        rte_ring_free(ctx->dma_ring);
    }
    if(ctx->dma_task_data_pool != NULL) {
        rte_mempool_free(ctx->dma_task_data_pool);
    }
    if(ctx->dma_task_pool != NULL) {
        rte_mempool_free(ctx->dma_task_pool);
    }

    dma_destroy(&ctx->dma_state);
    DOCA_LOG_INFO("TOP resources destroyed");
}

int
main(int argc, char **argv)
{
    top_ctx_t ctx;
    void *worker_args[MAX_WORKER_LCORE];
    unsigned int lcore_id;
    int worker_id;
    int exit_status;
    int i;

    memset(&ctx, 0, sizeof(ctx));
    memset(worker_args, 0, sizeof(worker_args));
    exit_status = EXIT_SUCCESS;

    /*
     * rte_eal_init() consumes DPDK EAL arguments but leaves argv[0] as the
     * program name. The first post-EAL application argument is therefore
     * argv[1], which is expected to be the config file path.
     */
    if(top_bootstrap(&ctx, &argc, &argv) < 0) {
        fprintf(stderr, "Bootstrap failed\n");
        return EXIT_FAILURE;
    }

    if(argc < 2 || argv[1] == NULL) {
        top_print_usage();
        rte_eal_cleanup();
        return EXIT_FAILURE;
    }

    if(top_config_load_file(argv[1], &ctx.config) < 0) {
        fprintf(stderr, "Failed to load config: %s\n", argv[1]);
        rte_eal_cleanup();
        top_config_parser_free(&ctx.config);
        return EXIT_FAILURE;
    }
    if(top_apply_cli_overrides(&ctx, argc, argv) < 0 ||
       top_config_validate(&ctx.config) < 0) {
        top_print_usage();
        rte_eal_cleanup();
        top_config_parser_free(&ctx.config);
        return EXIT_FAILURE;
    }
    DOCA_LOG_INFO("Loaded config file %s", argv[1]);

    if(top_init(&ctx) < 0) {
        fprintf(stderr, "Initialization failed\n");
        exit_status = EXIT_FAILURE;
        goto cleanup;
    }
    if(top_trace_start(&ctx) < 0) {
        fprintf(stderr, "Failed to start DPU trace monitor\n");
        exit_status = EXIT_FAILURE;
        goto cleanup;
    }
    DOCA_LOG_INFO("top_init complete: eid=%d sid=%d mappers=%d reducers=%d",
        ctx.eid, ctx.sid, ctx.num_mapper, ctx.num_reducer);

    /* top_init already set worker_cnt from the topology and the available
     * lcores.  There used to be a setter called here with that same value;
     * it could only ever have done harm, because rid -> worker routing is
     * rid % worker_cnt and the rings were sized before this point. */
    DOCA_LOG_INFO("Launching %d worker lcores", ctx.worker_cnt);

    /*
     * top_init() initializes the worker barrier to 0. Workers launched below
     * each do sem_wait/sem_post, so they remain blocked until release_workers
     * posts once after all launches have either succeeded or aborted.
     */

    worker_id = 0;
    RTE_LCORE_FOREACH_WORKER(lcore_id) {
        if(worker_id >= ctx.worker_cnt) {
            break;
        }

        switch(ctx.config.mode) {
        case TOP_MODE_REDUCE:
        case TOP_MODE_DISTINCT:
        case TOP_MODE_FILTER:
        case TOP_MODE_TOPK:
        case TOP_MODE_SKYLINE:
        case TOP_MODE_SEMIJOIN: {
            struct worker_reduce_distinct_args *args = malloc(sizeof(*args));
            if(args == NULL) {
                DOCA_LOG_ERR("Failed to allocate worker %d args", worker_id);
                exit_status = EXIT_FAILURE;
                goto release_workers;
            }
            args->ctx = &ctx;
            args->worker_id = worker_id;
            args->mapper_call_ratio = 0;
            args->read_aggr_call_ratio = 0;
            worker_args[worker_id] = args;
            rte_eal_remote_launch(worker_reduce_distinct_run_arg, args, lcore_id);
            break;
        }
        case TOP_MODE_SORT: {
            struct worker_sort_args *args = malloc(sizeof(*args));
            if(args == NULL) {
                DOCA_LOG_ERR("Failed to allocate worker %d args", worker_id);
                exit_status = EXIT_FAILURE;
                goto release_workers;
            }
            args->ctx = &ctx;
            args->worker_id = worker_id;
            args->mapper_call_ratio = 0;
            args->read_sort_call_ratio = 0;
            worker_args[worker_id] = args;
            rte_eal_remote_launch(worker_sort_run_arg, args, lcore_id);
            break;
        }
        case TOP_MODE_BYPASS: {
            struct worker_bypass_args *args = malloc(sizeof(*args));
            if(args == NULL) {
                DOCA_LOG_ERR("Failed to allocate worker %d args", worker_id);
                exit_status = EXIT_FAILURE;
                goto release_workers;
            }
            args->ctx = &ctx;
            args->worker_id = worker_id;
            worker_args[worker_id] = args;
            rte_eal_remote_launch(worker_bypass_run_arg, args, lcore_id);
            break;
        }
        default:
            DOCA_LOG_ERR("Unsupported mode %d", ctx.config.mode);
            exit_status = EXIT_FAILURE;
            goto release_workers;
        }

        ++worker_id;
    }

    if(exit_status == EXIT_SUCCESS && top_start_rnet(&ctx) < 0) {
        DOCA_LOG_ERR("Failed to start RNET after worker launch");
        exit_status = EXIT_FAILURE;
    }

    /* Give RNET OOB + QP handshake time to stabilize before workers begin
     * pushing data.  Matches the 2 s startup delay used by the RNET stress
     * test (stress_test_remote.py / rnet_mr_test.c). */
    if(exit_status == EXIT_SUCCESS) {
        sleep(2);
    }

release_workers:
    /* If launch failed mid-way, set force_quit so already-launched workers
     * drain and exit rather than spinning indefinitely. */
    if(exit_status != EXIT_SUCCESS) {
        ctx.force_quit = true;
    }
    sem_post(&ctx.worker_all_started);

    if(exit_status == EXIT_SUCCESS) {
        DOCA_LOG_INFO("Workers released; entering scheduler loop");
        top_scheduler_run(&ctx);
        DOCA_LOG_INFO("Scheduler returned; waiting for workers");
    }

    RTE_LCORE_FOREACH_WORKER(lcore_id) {
        rte_eal_wait_lcore(lcore_id);
    }
    DOCA_LOG_INFO("All worker lcores joined");

    /* _run_arg functions do not free their arg structs; main owns them. */
    for(i = 0; i < MAX_WORKER_LCORE; ++i) {
        free(worker_args[i]);
        worker_args[i] = NULL;
    }

cleanup:
    DOCA_LOG_INFO("top_dpu exiting with status %d", exit_status);
    top_trace_stop(&ctx);
    top_destroy_resources(&ctx);
    rte_eal_cleanup();
    top_config_parser_free(&ctx.config);
    return exit_status;
}
