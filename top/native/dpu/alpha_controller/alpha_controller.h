#ifndef TOP_ALPHA_CONTROLLER_H
#define TOP_ALPHA_CONTROLLER_H

#include <stdbool.h>
#include <stdint.h>
#include <stdatomic.h>
#include <stddef.h>

#include <alpha_controller/rate_estimator.h>

#define TOP_ALPHA_SCALE UINT32_C(1000000)

typedef struct alpha_controller_config {
    bool active;
    bool allow_no_reduction; /* Include gamma = 1 in feasibility observations. */
    bool hold_on_infeasible; /* Keep alpha when the admissible interval is empty. */
    double initial_alpha;
    double ewma_weight;
    uint64_t queue_low_bytes;
    uint64_t queue_high_bytes;
    double completion_slack;
} alpha_controller_config_t;

/*
 * What the controller believes about its surroundings right now.
 *
 * These arrive per tick from the runtime estimators rather than from
 * configuration, because a rate limiter is something a person imposes and the
 * system cannot know it is there.  `valid` is false until every quantity has
 * been measured well enough to trust; while it is false the controller holds
 * the fixed alpha rather than acting on half-formed numbers.
 */
typedef struct alpha_environment {
    bool valid;
    bool output_ratio_valid;
    double input_rate_bytes_per_sec;
    double compute_rate_bytes_per_sec;
    double network_rate_bytes_per_sec;
    double output_ratio;
} alpha_environment_t;

typedef struct alpha_controller {
    atomic_flag snapshot_lock;
    double theoretical_lower;
    double theoretical_upper;
    bool bounds_valid;
    alpha_controller_config_t config;
    alpha_environment_t env;
    _Atomic(uint32_t) alpha_scaled;
    _Atomic(uint32_t) proposal_scaled;
    _Atomic(uint64_t) queue_bytes;
    _Atomic(bool) infeasible;
    _Atomic(bool) env_valid;
    _Atomic(uint64_t) updates;
} alpha_controller_t;

typedef struct alpha_controller_snapshot {
    bool bounds_valid;
    bool output_ratio_valid;
    double alpha;
    double proposal;
    double lower;
    double upper;
    uint64_t queue_bytes;
    bool infeasible;
    bool env_valid;
    uint64_t updates;
    double input_rate_bytes_per_sec;
    double compute_rate_bytes_per_sec;
    double network_rate_bytes_per_sec;
    double output_ratio;
} alpha_controller_snapshot_t;

/*
 * The four estimators, plus the optional pins that override them.
 *
 * A nonzero pin means somebody asserted a value in the config instead of
 * letting the runtime measure it.  That is supported for debugging and for
 * the case where an estimate is known to be bad, but it is not the normal
 * path: a pinned number is a claim about the environment that nothing will
 * check, and it reintroduces exactly the coupling the estimators exist to
 * remove.
 */
typedef struct alpha_estimators {
    rate_estimator_t  network;
    rate_estimator_t  input;
    rate_estimator_t  compute;
    ratio_estimator_t output;

    double pin_network_rate;
    double pin_input_rate;
    double pin_compute_rate;
    double pin_output_ratio;
} alpha_estimators_t;

void alpha_estimators_init(alpha_estimators_t *est, double ewma_weight,
    double busy_threshold, uint32_t min_samples, double link_rate,
    uint64_t output_min_bytes, double output_tolerance,
    uint32_t output_stable_windows);

/*
 * Fold one tick of raw counters into the estimates and report what the
 * controller should believe.  env->valid is true only when every quantity is
 * either pinned or has enough qualifying samples behind it: a partially known
 * environment is not a usable one, because the bounds need all four.
 */
void alpha_estimators_observe(alpha_estimators_t *est,
    uint64_t network_completed_bytes, uint64_t network_busy_ns,
    uint64_t input_bytes, uint64_t compute_bytes, uint64_t compute_ns,
    uint64_t output_bytes, uint64_t now_ns, alpha_environment_t *env);

int alpha_controller_init(alpha_controller_t *controller,
    const alpha_controller_config_t *config);
bool alpha_environment_bounds(const alpha_environment_t *env, double completion_slack,
    double *lower, double *upper);
/*
 * One control step.  queue_bytes is the current send backlog; env is what the
 * estimators currently believe about the machine.  When env->valid is false
 * the controller records the backlog and otherwise leaves alpha alone: acting
 * on an environment it has not measured yet would be guessing.
 */
void alpha_controller_tick(alpha_controller_t *controller, uint64_t queue_bytes,
    const alpha_environment_t *env);
double alpha_controller_get(const alpha_controller_t *controller);
void alpha_controller_snapshot(alpha_controller_t *controller,
    alpha_controller_snapshot_t *snapshot);

#endif
