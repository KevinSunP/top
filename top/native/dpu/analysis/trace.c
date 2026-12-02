#include <analysis/trace.h>
#include <analysis/actual_alpha.h>

#include <block_metadata.h>
#include <top_ctx.h>

#include <errno.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>

static int
trace_mkdir_p(const char *path)
{
    char buffer[PATH_MAX];
    size_t len;

    if(path == NULL || path[0] == '\0') {
        return -1;
    }
    len = strlen(path);
    if(len >= sizeof(buffer)) {
        return -1;
    }
    memcpy(buffer, path, len + 1);
    for(char *cursor = buffer + 1; *cursor != '\0'; ++cursor) {
        if(*cursor != '/') {
            continue;
        }
        *cursor = '\0';
        if(mkdir(buffer, 0755) != 0 && errno != EEXIST) {
            return -1;
        }
        *cursor = '/';
    }
    return (mkdir(buffer, 0755) == 0 || errno == EEXIST) ? 0 : -1;
}

static uint64_t
trace_timestamp_ns(const struct timespec *ts)
{
    return (uint64_t)ts->tv_sec * UINT64_C(1000000000) + (uint64_t)ts->tv_nsec;
}

/* Align the first sample to a wall-clock boundary. Cross-node alignment also
 * requires synchronized system clocks; the runner checks the chrony state. */
static void
trace_next_tick(struct timespec *ts, long interval_ns)
{
    long remainder;

    clock_gettime(CLOCK_REALTIME, ts);
    remainder = ts->tv_nsec % interval_ns;
    ts->tv_nsec += interval_ns - remainder;
    while(ts->tv_nsec >= 1000L * 1000L * 1000L) {
        ++ts->tv_sec;
        ts->tv_nsec -= 1000L * 1000L * 1000L;
    }
}

static void *
trace_thread_main(void *arg)
{
    top_trace_t *trace = arg;
    struct timespec tick;
    const long interval_ns = trace->interval_ns;
    actual_alpha_t actual = {0};

    trace_next_tick(&tick, interval_ns);
    while(!atomic_load_explicit(&trace->stop, memory_order_acquire)) {
        uint64_t timestamp;

        (void)clock_nanosleep(CLOCK_REALTIME, TIMER_ABSTIME, &tick, NULL);
        timestamp = trace_timestamp_ns(&tick);
        alpha_controller_snapshot_t alpha;
        const top_observation_t *obs = &trace->ctx->obs;
        alpha_controller_snapshot(&trace->ctx->alpha_controller, &alpha);
        top_mapper_snapshot_t mapper =
            top_observation_mapper_snapshot(&trace->ctx->obs);
        actual_alpha_sample(&actual, mapper.input_bytes, mapper.selected_bytes,
            trace->ctx->config.trace.alpha_ewma_weight);
        fprintf(trace->fp, "%llu", (unsigned long long)timestamp);
        for(int index = 0; index < TOP_TRACE_COUNTER_COUNT; ++index) {
            uint64_t value = atomic_load_explicit(&trace->bytes[index], memory_order_relaxed);
            fprintf(trace->fp, ",%llu", (unsigned long long)value);
        }
        fprintf(trace->fp, ",%llu", (unsigned long long)rnet_get_sent_payload_bytes());
        fprintf(trace->fp,
            ",%.6f,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%.6f,%.6f,%.6f,%.6f,%d,%llu",
            rnet_get_send_pool_occupancy(),
            (unsigned long long)rnet_get_pending_payload_bytes(),
            (unsigned long long)rnet_get_rate_limit_wait_ns(),
            (unsigned long long)mapper.input_bytes,
            (unsigned long long)mapper.selected_bytes,
            (unsigned long long)top_observation_read(&obs->mapper_bypass_bytes),
            (unsigned long long)top_observation_read(&obs->mapper_output_bytes),
            (unsigned long long)top_observation_read(&obs->mapper_compute_ns),
            (unsigned long long)top_observation_read(&obs->mapper_remote_input_bytes),
            (unsigned long long)top_observation_read(&obs->mapper_remote_selected_bytes),
            (unsigned long long)top_observation_read(&obs->mapper_remote_compute_ns),
            alpha.alpha, alpha.proposal, alpha.lower, alpha.upper,
            alpha.infeasible ? 1 : 0,
            (unsigned long long)alpha.updates);
        /* What the controller currently believes about the machine, so a
         * decision in the trace can be read against the evidence for it. */
        fprintf(trace->fp, ",%d,%.17g,%.17g,%.17g,%.17g,%d",
            alpha.env_valid ? 1 : 0,
            alpha.network_rate_bytes_per_sec,
            alpha.input_rate_bytes_per_sec,
            alpha.compute_rate_bytes_per_sec,
            alpha.output_ratio, alpha.output_ratio_valid);
        const char *mode = trace->ctx->config.alpha.mode == TOP_ALPHA_ACTIVE
            ? "active" : trace->ctx->config.alpha.mode == TOP_ALPHA_PASSIVE
            ? "passive" : "static";
        fprintf(trace->fp, ",%s,%d,%llu,%llu,%llu,%.9g,%.9g,%d,%.9g",
            mode, alpha.bounds_valid,
            (unsigned long long)mapper.eliminated_bytes,
            (unsigned long long)mapper.second_pass_bytes,
            (unsigned long long)mapper.second_pass_blocks,
            actual.value, actual.seeded ? actual.ewma : NAN, actual.valid,
            mapper.input_bytes ? (double)mapper.eliminated_bytes / mapper.input_bytes : NAN);
        fputc('\n', trace->fp);
        fflush(trace->fp);
        tick.tv_nsec += interval_ns;
        while(tick.tv_nsec >= 1000L * 1000L * 1000L) {
            ++tick.tv_sec;
            tick.tv_nsec -= 1000L * 1000L * 1000L;
        }
    }
    return NULL;
}

int
top_trace_start(struct top_ctx *ctx)
{
    char path[PATH_MAX];
    const char *dir;
    top_trace_t *trace;

    if(ctx == NULL) {
        return -1;
    }
    trace = &ctx->trace;
    memset(trace, 0, sizeof(*trace));
    trace->ctx = ctx;

    /* Environment monitoring runs in the scheduler. Without CSV output,
     * there is no consumer for this sampler or its directional counters. */
    if(!ctx->config.trace.enable || !ctx->config.trace.write_enable) {
        return 0;
    }

    trace->interval_ns = (ctx->config.trace.interval_ms > 0) ?
        (long)ctx->config.trace.interval_ms * 1000L * 1000L :
        100L * 1000L * 1000L;

    if(ctx->config.trace.path != NULL && ctx->config.trace.path[0] != '\0') {
        char *slash;

        if(snprintf(path, sizeof(path), "%s", ctx->config.trace.path) >=
            (int)sizeof(path)) {
            return -1;
        }
        /* Create the leading directories so an explicit path does not have to
         * be preceded by a manual mkdir on every node. */
        slash = strrchr(path, '/');
        if(slash != NULL && slash != path) {
            *slash = '\0';
            if(trace_mkdir_p(path) < 0) {
                return -1;
            }
            *slash = '/';
        }
    } else {
        dir = (ctx->config.output.dir != NULL &&
            ctx->config.output.dir[0] != '\0') ?
            ctx->config.output.dir : "results";
        if(trace_mkdir_p(dir) < 0 ||
            snprintf(path, sizeof(path), "%s/dpu_trace.csv", dir) >=
                (int)sizeof(path)) {
            return -1;
        }
    }
    trace->fp = fopen(path, "w");
    if(trace->fp == NULL) {
        return -1;
    }
    fprintf(trace->fp,
        "timestamp_realtime_ns,host_to_dpu_bytes,dpu_to_dpu_local_bypass_bytes,"
        "dpu_to_dpu_remote_bypass_bytes,dpu_to_dpu_local_result_bytes,dpu_to_dpu_remote_result_bytes,"
        "dpu_to_host_bytes,spill_push_bytes,spill_retrieve_bytes,rnet_sent_bytes,"
        "rnet_send_pool_occupancy,rnet_pending_bytes,rnet_rate_limit_wait_ns,mapper_input_bytes,"
        "mapper_selected_bytes,mapper_bypass_bytes,mapper_output_bytes,mapper_compute_ns,"
        "mapper_remote_input_bytes,mapper_remote_selected_bytes,mapper_remote_compute_ns,alpha,"
        "alpha_queue_proposal,alpha_lower,alpha_upper,alpha_infeasible,alpha_updates,env_valid,"
        "est_network_rate_bytes_per_sec,est_input_rate_bytes_per_sec,est_compute_rate_bytes_per_sec,"
        "est_output_ratio,est_output_ratio_valid,alpha_mode,alpha_bounds_valid,eliminated_bytes,"
        "second_pass_bytes,second_pass_blocks,alpha_actual,alpha_actual_ewma,"
        "alpha_actual_valid,mapper_reduction_ratio\n");
    fflush(trace->fp);
    atomic_store_explicit(&trace->stop, false, memory_order_release);
    if(pthread_create(&trace->thread, NULL, trace_thread_main, trace) != 0) {
        fclose(trace->fp);
        trace->fp = NULL;
        return -1;
    }
    trace->started = true;
    return 0;
}

void
top_trace_stop(struct top_ctx *ctx)
{
    top_trace_t *trace;

    if(ctx == NULL) {
        return;
    }
    trace = &ctx->trace;
    if(!trace->started) {
        return;
    }
    atomic_store_explicit(&trace->stop, true, memory_order_release);
    (void)pthread_join(trace->thread, NULL);
    fclose(trace->fp);
    trace->fp = NULL;
    trace->started = false;
}

void
top_trace_record_event(struct top_ctx *ctx, const char *event,
    const struct block_metadata_t *block_meta)
{
    enum top_trace_counter counter;
    size_t bytes;
    bool bypass;

    if(ctx == NULL || event == NULL || block_meta == NULL ||
        !top_trace_enabled(&ctx->trace)) {
        return;
    }
    bytes = block_meta->size;
    bypass = (block_meta->flag & BLOCK_META_FLAG_BYPASS) != 0;
    if(strcmp(event, "host_to_dpu_arrive") == 0) {
        counter = TOP_TRACE_HOST_TO_DPU;
    } else if(strcmp(event, "dpu_to_host_arrive") == 0) {
        counter = TOP_TRACE_DPU_TO_HOST;
    } else if(strcmp(event, "queued_local") == 0) {
        counter = bypass ? TOP_TRACE_DPU_TO_DPU_LOCAL_BYPASS : TOP_TRACE_DPU_TO_DPU_LOCAL_RESULT;
    } else if(strcmp(event, "queued_remote") == 0) {
        counter = bypass ? TOP_TRACE_DPU_TO_DPU_REMOTE_BYPASS : TOP_TRACE_DPU_TO_DPU_REMOTE_RESULT;
    } else if(strcmp(event, "spill_push") == 0) {
        counter = TOP_TRACE_SPILL_PUSH;
    } else if(strcmp(event, "spill_retrieve") == 0) {
        counter = TOP_TRACE_SPILL_RETRIEVE;
    } else {
        return;
    }
    atomic_fetch_add_explicit(&ctx->trace.bytes[counter], bytes, memory_order_relaxed);
}
