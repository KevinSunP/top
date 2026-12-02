#ifndef TOP_ANALYSIS_OBSERVATION_H
#define TOP_ANALYSIS_OBSERVATION_H

#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>

typedef struct top_mapper_snapshot {
    uint64_t input_bytes, selected_bytes, eliminated_bytes;
    uint64_t second_pass_bytes, second_pass_blocks;
} top_mapper_snapshot_t;

/* Optional monitoring. Progress needed by the watchdog is kept separately. */
typedef struct top_observation {
    bool enabled;
    atomic_flag lock;
    top_mapper_snapshot_t mapper;
    /* Host -> DPU payload after DMA completion and work-ring enqueue.
     * Differentiating this measures accepted arrivals, not Host offered load. */
    _Atomic(uint64_t) host_to_dpu_bytes;

    /* Summed across workers: time spent with nothing to process.  Subtracting
     * it from wall time gives the current stage-busy estimate. This includes
     * forwarding and blocked sends. */
    _Atomic(uint64_t) worker_idle_ns;

    /* First-pass bypass, aggregator output and time inside aggregation. */
    _Atomic(uint64_t) mapper_bypass_bytes;
    _Atomic(uint64_t) mapper_output_bytes;
    _Atomic(uint64_t) mapper_compute_ns;

    /* The same, restricted to blocks bound for a remote reducer.  Only those
     * cross the network, so only they bear on the network-side bounds. */
    _Atomic(uint64_t) mapper_remote_input_bytes;
    _Atomic(uint64_t) mapper_remote_selected_bytes;
    _Atomic(uint64_t) mapper_remote_compute_ns;
} top_observation_t;

static inline void
top_observation_add(_Atomic(uint64_t) *counter, uint64_t value)
{
    if(value != 0) {
        atomic_fetch_add_explicit(counter, value, memory_order_relaxed);
    }
}

static inline uint64_t
top_observation_read(const _Atomic(uint64_t) *counter)
{
    return atomic_load_explicit(counter, memory_order_relaxed);
}

static inline void
top_observation_record_host_to_dpu(top_observation_t *obs, uint64_t bytes)
{
    if(obs != NULL && obs->enabled) top_observation_add(&obs->host_to_dpu_bytes, bytes);
}

/* One worker found nothing to do and slept for this long. */
static inline void
top_observation_record_worker_idle(top_observation_t *obs, uint64_t ns)
{
    if(obs != NULL && obs->enabled) top_observation_add(&obs->worker_idle_ns, ns);
}

/*
 * Publish one original block after both selection decisions. The sampler
 * must never see supplemental selection without its original denominator.
 */
static inline void
top_observation_record_mapper(top_observation_t *obs, uint64_t input_bytes,
    uint64_t first_selected_bytes, uint64_t second_bytes, uint64_t eliminated_bytes,
    uint64_t compute_ns, bool remote_destination)
{
    if(obs == NULL || !obs->enabled) return;

    uint64_t selected_bytes = first_selected_bytes + second_bytes;
    while(atomic_flag_test_and_set_explicit(&obs->lock, memory_order_acquire)) {}
    obs->mapper.input_bytes += input_bytes;
    obs->mapper.selected_bytes += selected_bytes;
    obs->mapper.eliminated_bytes += eliminated_bytes;
    obs->mapper.second_pass_bytes += second_bytes;
    obs->mapper.second_pass_blocks += second_bytes != 0;
    atomic_flag_clear_explicit(&obs->lock, memory_order_release);
    top_observation_add(&obs->mapper_bypass_bytes, input_bytes - first_selected_bytes);
    top_observation_add(&obs->mapper_compute_ns, compute_ns);
    if(remote_destination) {
        top_observation_add(&obs->mapper_remote_input_bytes, input_bytes);
        top_observation_add(&obs->mapper_remote_selected_bytes, selected_bytes);
        top_observation_add(&obs->mapper_remote_compute_ns, compute_ns);
    }
}

/*
 * Bytes the mapper aggregator gave back, whether immediately as a rejected
 * remainder or later as a dump. After the final drain, selected minus output
 * equals elimination. Before then it also includes resident records.
 *
 * What is still held inside the aggregator has not been counted yet, so this
 * is a lower bound on the output and the shrink ratio derived from it is a
 * lower bound too.  The gap is bounded by the aggregator's capacity.
 */
static inline void
top_observation_record_mapper_output(top_observation_t *obs, uint64_t bytes)
{
    if(obs != NULL && obs->enabled) top_observation_add(&obs->mapper_output_bytes, bytes);
}

static inline top_mapper_snapshot_t
top_observation_mapper_snapshot(top_observation_t *obs)
{
    top_mapper_snapshot_t snapshot;
    while(atomic_flag_test_and_set_explicit(&obs->lock, memory_order_acquire)) {}
    snapshot = obs->mapper;
    atomic_flag_clear_explicit(&obs->lock, memory_order_release);
    return snapshot;
}

#endif  /* TOP_ANALYSIS_OBSERVATION_H */
