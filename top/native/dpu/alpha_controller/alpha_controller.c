#include <alpha_controller/alpha_controller.h>

#include <math.h>
#include <stddef.h>
#include <string.h>

static double clamp01(double value)
{
    if(value < 0.0) return 0.0;
    if(value > 1.0) return 1.0;
    return value;
}

static uint32_t encode_alpha(double value)
{
    return (uint32_t)llround(clamp01(value) * (double)TOP_ALPHA_SCALE);
}

static double decode_alpha(uint32_t value)
{
    return (double)value / (double)TOP_ALPHA_SCALE;
}

/* The admissible interval, given what we currently believe about the machine.
 * lower: alpha must be at least this or the combine does not shrink the
 *        stream enough for the network to keep up with the input.
 * upper: alpha may be at most this or the DPU cannot compute its share in
 *        time, either against the arriving input or against the deadline the
 *        network imposes.
 * Returns false when the environment is not measured yet. */
bool
alpha_environment_bounds(const alpha_environment_t *env, double completion_slack,
    double *lower, double *upper)
{
    double alpha_max;

    if(env == NULL || lower == NULL || upper == NULL || !env->valid ||
        !isfinite(env->input_rate_bytes_per_sec) || !isfinite(env->compute_rate_bytes_per_sec) ||
        !isfinite(env->network_rate_bytes_per_sec) || !isfinite(env->output_ratio) ||
        !isfinite(completion_slack) || completion_slack < 0.0 ||
        env->input_rate_bytes_per_sec <= 0.0 ||
        env->compute_rate_bytes_per_sec <= 0.0 ||
        env->network_rate_bytes_per_sec <= 0.0 ||
        env->output_ratio < 0.0 || env->output_ratio > 1.0) {
        return false;
    }

    *lower = env->output_ratio == 1.0
        ? (env->network_rate_bytes_per_sec >= env->input_rate_bytes_per_sec ? 0.0 : INFINITY)
        : fmax(0.0, (1.0 - env->network_rate_bytes_per_sec /
          env->input_rate_bytes_per_sec) / (1.0 - env->output_ratio));
    alpha_max = clamp01((1.0 + completion_slack) *
        env->compute_rate_bytes_per_sec / env->network_rate_bytes_per_sec);
    *upper = fmin(1.0, env->compute_rate_bytes_per_sec /
        env->input_rate_bytes_per_sec);
    *upper = fmin(*upper, alpha_max);
    return true;
}

int
alpha_controller_init(alpha_controller_t *controller,
    const alpha_controller_config_t *config)
{
    if(controller == NULL || config == NULL ||
        config->initial_alpha < 0.0 || config->initial_alpha > 1.0) {
        return -1;
    }
    if(config->active &&
        (config->ewma_weight <= 0.0 || config->ewma_weight > 1.0 ||
         config->queue_high_bytes <= config->queue_low_bytes ||
         config->completion_slack < 0.0)) {
        return -1;
    }

    memset(controller, 0, sizeof(*controller));
    atomic_flag_clear(&controller->snapshot_lock);
    controller->config = *config;

    /* Start at the configured alpha and stay there until the estimators have
     * something to say.  There are no bounds to project onto yet: nothing has
     * been measured, and inventing an interval from configuration is exactly
     * what this controller is meant not to do. */
    atomic_init(&controller->alpha_scaled, encode_alpha(config->initial_alpha));
    atomic_init(&controller->proposal_scaled, encode_alpha(config->initial_alpha));
    atomic_init(&controller->queue_bytes, 0);
    atomic_init(&controller->infeasible, false);
    atomic_init(&controller->env_valid, false);
    atomic_init(&controller->updates, 0);
    return 0;
}

void
alpha_controller_tick(alpha_controller_t *controller, uint64_t queue_bytes,
    const alpha_environment_t *env)
{
    double proposal;
    double lower;
    double upper;
    double projected;
    double previous;
    double smoothed;
    const alpha_controller_config_t *cfg;

    if(controller == NULL) return;
    while(atomic_flag_test_and_set_explicit(&controller->snapshot_lock,
        memory_order_acquire)) {}
    atomic_store_explicit(&controller->queue_bytes, queue_bytes,
                          memory_order_relaxed);
    if(env != NULL) {
        controller->env = *env;
        atomic_store_explicit(&controller->env_valid, env->valid,
                              memory_order_release);
    }
    cfg = &controller->config;

    controller->bounds_valid = (cfg->allow_no_reduction || controller->env.output_ratio < 1.0) &&
        alpha_environment_bounds(&controller->env,
        cfg->completion_slack, &lower, &upper);
    if(!controller->bounds_valid) {
        /* Nothing measured well enough yet.  Hold the configured alpha rather
         * than steer on a number we do not have. */
        atomic_flag_clear_explicit(&controller->snapshot_lock, memory_order_release);
        return;
    }
    controller->theoretical_lower = lower;
    controller->theoretical_upper = upper;
    atomic_store_explicit(&controller->infeasible, lower > upper, memory_order_relaxed);
    if(!cfg->active) {
        atomic_flag_clear_explicit(&controller->snapshot_lock, memory_order_release);
        return;
    }

    if(queue_bytes < cfg->queue_low_bytes) {
        proposal = 0.0;
    } else if(queue_bytes > cfg->queue_high_bytes) {
        proposal = 1.0;
    } else {
        proposal = (double)(queue_bytes - cfg->queue_low_bytes) /
            (double)(cfg->queue_high_bytes - cfg->queue_low_bytes);
    }

    atomic_store_explicit(&controller->proposal_scaled, encode_alpha(proposal),
                          memory_order_relaxed);
    atomic_fetch_add_explicit(&controller->updates, 1, memory_order_relaxed);

    if(lower > upper) {
        /* Apply the configured policy for an empty admissible interval. */
        atomic_store_explicit(&controller->infeasible, true, memory_order_release);
        if(!cfg->hold_on_infeasible)
            atomic_store_explicit(&controller->alpha_scaled, 0, memory_order_release);
        atomic_flag_clear_explicit(&controller->snapshot_lock, memory_order_release);
        return;
    }

    atomic_store_explicit(&controller->infeasible, false, memory_order_release);
    projected = fmin(upper, fmax(lower, proposal));
    previous = alpha_controller_get(controller);
    smoothed = previous + cfg->ewma_weight * (projected - previous);
    smoothed = fmin(upper, fmax(lower, smoothed));
    atomic_store_explicit(&controller->alpha_scaled, encode_alpha(smoothed),
                          memory_order_release);
    atomic_flag_clear_explicit(&controller->snapshot_lock, memory_order_release);
}

double
alpha_controller_get(const alpha_controller_t *controller)
{
    if(controller == NULL) return 0.0;
    return decode_alpha(atomic_load_explicit(&controller->alpha_scaled,
        memory_order_acquire));
}

void
alpha_controller_snapshot(alpha_controller_t *controller,
    alpha_controller_snapshot_t *snapshot)
{
    if(controller == NULL || snapshot == NULL) return;
    while(atomic_flag_test_and_set_explicit(&controller->snapshot_lock,
        memory_order_acquire)) {}
    snapshot->alpha = alpha_controller_get(controller);
    snapshot->proposal = decode_alpha(atomic_load_explicit(
        &controller->proposal_scaled, memory_order_relaxed));
    snapshot->bounds_valid = controller->bounds_valid;
    snapshot->lower = controller->bounds_valid ? controller->theoretical_lower : NAN;
    snapshot->upper = controller->bounds_valid ? controller->theoretical_upper : NAN;
    snapshot->queue_bytes = atomic_load_explicit(&controller->queue_bytes,
        memory_order_relaxed);
    snapshot->infeasible = atomic_load_explicit(&controller->infeasible,
        memory_order_acquire);
    snapshot->env_valid = atomic_load_explicit(&controller->env_valid,
        memory_order_acquire);
    snapshot->updates = atomic_load_explicit(&controller->updates,
        memory_order_relaxed);
    snapshot->input_rate_bytes_per_sec = controller->env.input_rate_bytes_per_sec;
    snapshot->compute_rate_bytes_per_sec = controller->env.compute_rate_bytes_per_sec;
    snapshot->network_rate_bytes_per_sec = controller->env.network_rate_bytes_per_sec;
    snapshot->output_ratio = controller->env.output_ratio;
    snapshot->output_ratio_valid = controller->env.output_ratio_valid;
    atomic_flag_clear_explicit(&controller->snapshot_lock, memory_order_release);
}

void
alpha_estimators_init(alpha_estimators_t *est, double ewma_weight,
    double busy_threshold, uint32_t min_samples, double link_rate,
    uint64_t output_min_bytes, double output_tolerance,
    uint32_t output_stable_windows)
{
    if(est == NULL) return;

    memset(est, 0, sizeof(*est));
    /* Only the network estimate gets the link rate as a ceiling: it is the
     * one quantity the hardware puts a hard bound on.  Nothing bounds how
     * fast a host can offer input or a core can aggregate. */
    rate_estimator_init(&est->network, ewma_weight, busy_threshold,
        min_samples, link_rate);
    rate_estimator_init(&est->input, ewma_weight, busy_threshold,
        min_samples, 0.0);
    rate_estimator_init(&est->compute, ewma_weight, busy_threshold,
        min_samples, 0.0);
    ratio_estimator_init(&est->output, output_min_bytes, output_tolerance,
        output_stable_windows);
}

void
alpha_estimators_observe(alpha_estimators_t *est,
    uint64_t network_completed_bytes, uint64_t network_busy_ns,
    uint64_t input_bytes, uint64_t compute_bytes, uint64_t compute_ns,
    uint64_t output_bytes, uint64_t now_ns, alpha_environment_t *env)
{
    bool ready = true;

    if(est == NULL || env == NULL) return;

    rate_estimator_observe(&est->network, network_completed_bytes,
        network_busy_ns, now_ns);
    /* An arrival rate is defined over wall time, so busy time is wall time
     * and the busy gate is deliberately a no-op here. */
    rate_estimator_observe(&est->input, input_bytes, now_ns, now_ns);
    /* A service rate is defined over the time actually spent serving. */
    rate_estimator_observe(&est->compute, compute_bytes, compute_ns, now_ns);
    ratio_estimator_observe(&est->output, output_bytes, compute_bytes);

    env->network_rate_bytes_per_sec = est->pin_network_rate;
    if(env->network_rate_bytes_per_sec <= 0.0) {
        env->network_rate_bytes_per_sec = rate_estimator_get(&est->network);
        ready = ready && rate_estimator_ready(&est->network);
    }
    env->input_rate_bytes_per_sec = est->pin_input_rate;
    if(env->input_rate_bytes_per_sec <= 0.0) {
        env->input_rate_bytes_per_sec = rate_estimator_get(&est->input);
        ready = ready && rate_estimator_ready(&est->input);
    }
    env->compute_rate_bytes_per_sec = est->pin_compute_rate;
    if(env->compute_rate_bytes_per_sec <= 0.0) {
        env->compute_rate_bytes_per_sec = rate_estimator_get(&est->compute);
        ready = ready && rate_estimator_ready(&est->compute);
    }
    env->output_ratio = est->pin_output_ratio;
    env->output_ratio_valid = est->pin_output_ratio > 0.0 ||
        ratio_estimator_ready(&est->output);
    if(env->output_ratio <= 0.0) {
        env->output_ratio = ratio_estimator_get(&est->output);
        ready = ready && ratio_estimator_ready(&est->output);
    }

    env->valid = ready;
}
