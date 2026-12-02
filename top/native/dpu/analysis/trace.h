#ifndef TOP_ANALYSIS_TRACE_H
#define TOP_ANALYSIS_TRACE_H

#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <pthread.h>

struct top_ctx;
struct block_metadata_t;

enum top_trace_counter {
    TOP_TRACE_HOST_TO_DPU = 0,
    TOP_TRACE_DPU_TO_DPU_LOCAL_BYPASS,
    TOP_TRACE_DPU_TO_DPU_REMOTE_BYPASS,
    TOP_TRACE_DPU_TO_DPU_LOCAL_RESULT,
    TOP_TRACE_DPU_TO_DPU_REMOTE_RESULT,
    TOP_TRACE_DPU_TO_HOST,
    TOP_TRACE_SPILL_PUSH,
    TOP_TRACE_SPILL_RETRIEVE,
    TOP_TRACE_COUNTER_COUNT,
};

typedef struct top_trace {
    struct top_ctx *ctx;
    /* Per-direction KV bytes for CSV output. */
    _Atomic(uint64_t) bytes[TOP_TRACE_COUNTER_COUNT];
    _Atomic(bool) stop;
    pthread_t thread;
    FILE *fp;
    long interval_ns;
    bool started;
} top_trace_t;

/*
 * True only while a trace is actually running.  Callers on the per-block path
 * must test this before doing any trace work: with the trace off the cost of
 * being instrumented has to be one bool load, not a string comparison chain.
 */
static inline bool
top_trace_enabled(const top_trace_t *trace)
{
    return trace != NULL && trace->started;
}

/*
 * Start the CSV sampling thread when both trace switches are set. Monitor-only
 * operation uses the scheduler without a CSV thread or directional counters.
 * Disabled CSV output is a normal configuration and returns success.
 */
int top_trace_start(struct top_ctx *ctx);
void top_trace_stop(struct top_ctx *ctx);
void top_trace_record_event(struct top_ctx *ctx, const char *event,
    const struct block_metadata_t *block_meta);
#endif
