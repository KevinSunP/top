#include "common/alpha.h"
#include <math.h>
#include <string.h>

static void update(ta_estimate *e, double value, double w, uint64_t now) {
    e->value = e->samples ? e->value + w * (value - e->value) : value;
    e->updated_ns = now;
    ++e->samples;
    e->ready = e->samples >= 3;
}
static bool fresh(const ta_estimate *e, uint64_t now, double seconds) {
    return e->ready && now - e->updated_ns <= seconds * TA_NS;
}
void ta_bounds(double input, double network, double compute, double gamma, double slack, double *lo,
               double *hi) {
    alpha_environment_t env = {.valid = true,
                               .input_rate_bytes_per_sec = input,
                               .network_rate_bytes_per_sec = network,
                               .compute_rate_bytes_per_sec = compute,
                               .output_ratio = gamma};
    *lo = *hi = NAN;
    alpha_environment_bounds(&env, slack, lo, hi);
}
void ta_estimator_init(ta_estimator *e, const ta_config *c) {
    memset(e, 0, sizeof(*e));
    e->alpha = c->alpha;
    e->lower = e->upper = NAN;
    e->reason = "warming";
    alpha_controller_config_t cfg = {
        .active = c->mode == TA_ACTIVE,
        .allow_no_reduction = true,
        .hold_on_infeasible = true,
        .initial_alpha = c->alpha,
        .ewma_weight = c->top.alpha.ewma_weight > 0 ? c->top.alpha.ewma_weight : .2,
        .queue_low_bytes =
            c->top.alpha.queue_low_bytes ? c->top.alpha.queue_low_bytes : 2 * c->block_bytes,
        .queue_high_bytes =
            c->top.alpha.queue_high_bytes ? c->top.alpha.queue_high_bytes : 4 * c->block_bytes,
        .completion_slack = c->completion_slack};
    if (alpha_controller_init(&e->controller, &cfg))
        ta_die("Controller initialization failed");
    e->alpha = e->proposal = alpha_controller_get(&e->controller);
    unsigned minimum = c->top.alpha.estimator_min_samples ? c->top.alpha.estimator_min_samples : 3;
    rate_estimator_init(&e->input_rate, .2, 0, minimum, 0);
    e->input_rate.accept_zero = true;
    rate_estimator_init(&e->network_rate, .2, c->top.alpha.estimator_busy_threshold, minimum,
                        c->top.rnet.link_rate_bytes_per_sec);
    for (unsigned i = 0; i < c->workers; i++)
        rate_estimator_init(&e->compute_rate[i], .2, 0, minimum, 0);
    ratio_estimator_init(
        &e->gamma_stability, 128 * sizeof(kv_pair_t), c->top.alpha.estimator_output_tolerance,
        c->top.alpha.estimator_output_stable_windows ? c->top.alpha.estimator_output_stable_windows
                                                     : 3);
}
static void observe_rate(ta_estimate *value, rate_estimator_t *rate, uint64_t total, uint64_t busy,
                         uint64_t now, double w, double scale) {
    rate->ewma_weight = w;
    if (rate_estimator_observe(rate, total, busy, now)) {
        value->value = rate->estimate * scale;
        value->updated_ns = now;
        value->samples = rate->samples;
        value->ready = rate->samples >= rate->min_samples;
    }
}
void ta_estimator_tick(ta_estimator *e, const ta_config *c, const ta_counts *v, uint64_t admitted,
                       const ta_network_sample *net, uint64_t now) {
    if (!e->previous_ns) {
        e->previous_ns = now;
        e->previous = *v;
        e->previous_net = *net;
        e->previous_admitted = admitted;
        rate_estimator_observe(&e->input_rate, admitted, now, now);
        rate_estimator_observe(&e->network_rate, net->completed, net->busy_ns, now);
        for (unsigned i = 0; i < c->workers; i++)
            rate_estimator_observe(&e->compute_rate[i], v->lane_selected[i], v->lane_compute_ns[i],
                                   now);
        return;
    }
    uint64_t dt = now - e->previous_ns;
    if (!dt)
        return;
    double w = c->estimate_tau > 0 ? -expm1(-(double)dt / (TA_NS * c->estimate_tau))
                                   : e->controller.config.ewma_weight;
    observe_rate(&e->input, &e->input_rate, admitted, now, now, w, 1);
    uint64_t selected = v->first_selected + v->second_selected;
    uint64_t previous = e->previous.first_selected + e->previous.second_selected;
    uint64_t ds = selected - previous, dd = v->eliminated - e->previous.eliminated;
    /* Sum independently measured lane service rates. Retain the oldest age. */
    e->compute = (ta_estimate){.ready = true, .updated_ns = now, .samples = UINT64_MAX};
    for (unsigned i = 0; i < c->workers; i++) {
        ta_estimate *lane = &e->lane_compute[i];
        observe_rate(lane, &e->compute_rate[i], v->lane_selected[i], v->lane_compute_ns[i], now, w,
                     1);
        e->compute.value += lane->value;
        e->compute.ready &= fresh(lane, now, c->freshness_seconds);
        if (lane->updated_ns < e->compute.updated_ns)
            e->compute.updated_ns = lane->updated_ns;
        if (lane->samples < e->compute.samples)
            e->compute.samples = lane->samples;
    }
    if (ds >= sizeof(kv_pair_t) * 128 && dd <= ds) {
        update(&e->gamma, 1 - (double)dd / ds, w, now);
        /* Check stability of the filtered ratio actually supplied to the formula.
         * The selected-byte guard above still requires new observations. */
        ratio_estimator_observe(&e->gamma_stability, (uint64_t)llround(e->gamma.value * ds), ds);
        e->gamma.ready = e->gamma.samples >= e->input_rate.min_samples &&
                         ratio_estimator_ready(&e->gamma_stability);
    }
    uint64_t busy = net->busy_ns - e->previous_net.busy_ns;
    uint64_t backlog = net->backlogged_ns - e->previous_net.backlogged_ns;
    uint64_t completed = net->completed - e->previous_net.completed;
    if (completed && busy >= dt * c->top.alpha.estimator_busy_threshold &&
        backlog >= dt * c->top.alpha.estimator_busy_threshold)
        observe_rate(&e->network, &e->network_rate, net->completed, net->busy_ns, now, w, 1);
    else {
        e->network_rate.last_total = net->completed;
        e->network_rate.last_busy_ns = net->busy_ns;
        e->network_rate.last_wall_ns = now;
    }
    double pin_input = c->top.alpha.input_rate_bytes_per_sec,
           pin_network = c->top.alpha.network_rate_bytes_per_sec;
    double pin_compute = c->top.alpha.compute_rate_bytes_per_sec,
           pin_gamma = c->top.alpha.output_ratio;
    e->valid =
        (pin_input > 0 || (fresh(&e->input, now, c->freshness_seconds) && e->input.value > 0)) &&
        (pin_compute > 0 || fresh(&e->compute, now, c->freshness_seconds)) &&
        (pin_gamma > 0 || fresh(&e->gamma, now, c->freshness_seconds)) &&
        (pin_network > 0 || fresh(&e->network, now, c->freshness_seconds));
    e->lower = e->upper = NAN;
    e->infeasible = false;
    e->reason = e->valid ? "observing" : "unavailable";
    alpha_environment_t env = {
        .valid = e->valid,
        .output_ratio_valid = pin_gamma > 0 || e->gamma.ready,
        .input_rate_bytes_per_sec = pin_input > 0 ? pin_input : e->input.value,
        .network_rate_bytes_per_sec = pin_network > 0 ? pin_network : e->network.value,
        .compute_rate_bytes_per_sec = pin_compute > 0 ? pin_compute : e->compute.value,
        .output_ratio = pin_gamma > 0 ? pin_gamma : e->gamma.value};
    alpha_controller_tick(&e->controller, net->pending, &env);
    alpha_controller_snapshot_t snapshot;
    alpha_controller_snapshot(&e->controller, &snapshot);
    e->valid = snapshot.bounds_valid;
    e->alpha = snapshot.alpha;
    e->proposal = snapshot.proposal;
    e->updates = snapshot.updates;
    if (snapshot.bounds_valid) {
        e->lower = snapshot.lower;
        e->upper = snapshot.upper;
        e->infeasible = snapshot.infeasible;
        e->reason = e->infeasible ? "infeasible" : c->mode == TA_ACTIVE ? "updated" : "observing";
    }
    e->previous_ns = now;
    e->previous = *v;
    e->previous_net = *net;
    e->previous_admitted = admitted;
}
