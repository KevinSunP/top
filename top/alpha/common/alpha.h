#ifndef TA_ALPHA_H
#define TA_ALPHA_H

#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>
#include <stdio.h>
#include <pthread.h>
#include <stdatomic.h>
#include "kv_pair/kv_pair.h"
#include "alpha_controller/alpha_controller.h"
#include "aggregator/kv_stream.h"
#include "configure/top_config_parser.h"

#define TA_WORKERS 32
#define TA_PHASES 64
#define TA_SLOTS 128
#define TA_MAGIC UINT32_C(0x54414c50)
#define TA_VERSION 2
#define TA_NS UINT64_C(1000000000)

enum ta_mode { TA_STATIC, TA_PASSIVE, TA_ACTIVE };
typedef struct {
    uint64_t duration_ns, input_bps, network_bps, seed;
    unsigned keys;
    double zipf;
} ta_phase;

typedef struct {
    top_config_t top;
    unsigned workers, slots, block_bytes, interval_ms, control_ms;
    unsigned cycles, nphases, port, input_port, drain_seconds;
    unsigned send_blocks, credits, cpu_base;
    int rnet_cpu, gid, operator_distinct;
    bool capture, fixed_values, fixed_trace;
    enum ta_mode mode;
    double alpha, watermark, estimate_tau, freshness_seconds, completion_slack;
    uint64_t run_id, start_realtime_ns, duration_ns;
    char out[1024], bind[64], peer[64], input_address[64], device[64];
    char reduce_name[16];
    char cc_dev[64], cc_rep[64], dma_dev[64], server[64];
    ta_phase phases[TA_PHASES];
    uint64_t trace_phase_bytes[TA_PHASES], trace_period_bytes, trace_total_bytes;
} ta_config;

/* Each observation describes complete original blocks. */
typedef struct {
    uint64_t input, first_selected, second_selected, eliminated, compute_ns;
    uint64_t output, resident, blocks, second_blocks, wait_ns;
    uint64_t probe_bytes;
    long double input_delay_byte_ns;
    uint64_t input_max_delay_ns;
    uint64_t phase_input[TA_PHASES], phase_selected[TA_PHASES];
    uint64_t lane_selected[TA_WORKERS], lane_compute_ns[TA_WORKERS];
} ta_counts;
typedef struct {
    pthread_mutex_t lock;
    ta_counts counts;
} ta_observation;

typedef struct {
    uint64_t posted, completed, transfer_posted, transfer_completed;
    uint64_t pending, busy_ns, backlogged_ns, limiter_wait_ns;
    uint64_t pending_blocks;
    uint64_t applied_rate, applied_ns;
    double occupancy;
} ta_network_sample;

typedef struct {
    double value;
    uint64_t updated_ns, samples;
    bool ready;
} ta_estimate;
typedef struct {
    alpha_controller_t controller;
    rate_estimator_t input_rate, network_rate, compute_rate[TA_WORKERS];
    ta_estimate lane_compute[TA_WORKERS];
    ta_estimate input, network, compute, gamma;
    ratio_estimator_t gamma_stability;
    ta_counts previous;
    ta_network_sample previous_net;
    uint64_t previous_ns;
    uint64_t previous_admitted;
    double alpha, lower, upper, proposal;
    bool valid, infeasible;
    const char *reason;
    uint64_t updates;
} ta_estimator;

typedef kv_stream_t ta_generator;

typedef struct {
    long double tokens;
    uint64_t last_ns, rate, burst;
} ta_pacer;

extern atomic_bool ta_stopped;
uint64_t ta_now(void);
uint64_t ta_realtime(void);
void ta_sleep(uint64_t ns);
void ta_signals(void);
void ta_pin(int cpu);
void ta_die(const char *format, ...);
int ta_config_read(const char *path, ta_config *cfg);
void ta_config_free(ta_config *cfg);
void ta_config_record(const ta_config *cfg);
unsigned ta_phase_at(const ta_config *cfg, uint64_t elapsed, unsigned *cycle);
void ta_schedule_init(ta_config *cfg);
uint64_t ta_schedule_released(const ta_config *cfg, uint64_t elapsed);
bool ta_schedule_next(const ta_config *cfg, uint64_t offset, unsigned *phase,
                      unsigned *bytes, uint64_t *release_ns);
uint64_t ta_start_monotonic(uint64_t realtime);
FILE *ta_file(const ta_config *cfg, const char *name);
FILE *ta_trace_file(const ta_config *cfg, const char *name);
void ta_event(FILE *fp, uint64_t start, const char *event, unsigned phase, uint64_t value);
void ta_pacer_init(ta_pacer *p, uint64_t rate, uint64_t burst, uint64_t now);
void ta_pacer_rate(ta_pacer *p, uint64_t rate, uint64_t now);
uint64_t ta_pacer_wait(ta_pacer *p, uint64_t bytes, uint64_t now);
void ta_observe(ta_observation *o, const ta_counts *delta, unsigned phase);
ta_counts ta_snapshot(ta_observation *o);
void ta_estimator_init(ta_estimator *e, const ta_config *c);
void ta_estimator_tick(ta_estimator *e, const ta_config *c, const ta_counts *v, uint64_t admitted,
                       const ta_network_sample *net, uint64_t now);
void ta_bounds(double input, double network, double compute, double gamma, double slack,
               double *lower, double *upper);

#endif
