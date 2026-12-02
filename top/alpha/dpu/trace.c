#include "runtime.h"
#include <math.h>

void ta_mapper_trace(FILE *fp, bool header, const ta_mapper *m, const ta_counts *v,
                     uint64_t admitted, const ta_network_sample *net, const ta_estimator *e,
                     uint64_t now, unsigned phase) {
    if (header) {
        fputs("timestamp_realtime_ns,timestamp_monotonic_ns,elapsed_ns,phase,source_active,input_"
              "target_bps,input_unlimited,network_cap_bps,admitted_bytes,input_bytes,first_"
              "selected_bytes,second_"
              "selected_bytes,eliminated_bytes,compute_ns,output_bytes,resident_bytes,blocks,"
              "second_blocks,forward_ns,probe_bytes,posted_bytes,completed_bytes,transfer_posted_"
              "bytes,transfer_completed_bytes,pending_bytes,network_busy_ns,network_backlogged_ns,"
              "limiter_wait_ns,network_occupancy,applied_network_bps,network_applied_monotonic_ns,"
              "estimator_monotonic_ns,control_alpha,proposal_alpha,lower_bound,upper_bound,bounds_"
              "valid,infeasible,controller_updates,reason,formula_input_bps,formula_network_bps,"
              "formula_compute_bps,formula_gamma,environment_pinned",
              fp);
        const char *names[] = {"input", "network", "compute", "gamma"};
        for (unsigned i = 0; i < 4; ++i)
            fprintf(fp, ",%s_estimate,%s_age_ns,%s_samples,%s_fresh", names[i], names[i], names[i],
                    names[i]);
        for (unsigned p = 0; p < m->cfg.nphases; ++p)
            fprintf(fp, ",phase_%u_input_bytes,phase_%u_selected_bytes", p, p);
        for (unsigned i = 0; i < m->cfg.workers; ++i)
            fprintf(fp, ",lane_%u_selected_bytes,lane_%u_compute_ns", i, i);
        fputc('\n', fp);
        return;
    }
#define U(value) fprintf(fp, "%llu,", (unsigned long long)(value))
    U(ta_realtime());
    U(now);
    U(now - m->start);
    U(phase);
    bool active = now - m->start < m->cfg.duration_ns;
    U(active);
    U(active && m->cfg.phases[phase].input_bps != UINT64_MAX ? m->cfg.phases[phase].input_bps : 0);
    U(active && m->cfg.phases[phase].input_bps == UINT64_MAX);
    U(m->cfg.phases[phase].network_bps);
    U(admitted);
    U(v->input);
    U(v->first_selected);
    U(v->second_selected);
    U(v->eliminated);
    U(v->compute_ns);
    U(v->output);
    U(v->resident);
    U(v->blocks);
    U(v->second_blocks);
    U(v->wait_ns);
    U(v->probe_bytes);
    U(net->posted);
    U(net->completed);
    U(net->transfer_posted);
    U(net->transfer_completed);
    U(net->pending);
    U(net->busy_ns);
    U(net->backlogged_ns);
    U(net->limiter_wait_ns);
    fprintf(fp, "%.9g,", net->occupancy);
    U(net->applied_rate);
    U(net->applied_ns);
    U(e->previous_ns);
    fprintf(fp, "%.9g,%.9g,%.9g,%.9g,%u,%u,%llu,%s", e->alpha, e->proposal, e->lower, e->upper,
            e->valid, e->infeasible, (unsigned long long)e->updates, e->reason);
    const alpha_environment_t *env = &e->controller.env;
    fprintf(fp, ",%.9g,%.9g,%.9g,%.9g,%u", env->input_rate_bytes_per_sec,
            env->network_rate_bytes_per_sec, env->compute_rate_bytes_per_sec, env->output_ratio,
            m->cfg.top.alpha.input_rate_bytes_per_sec > 0 ||
                m->cfg.top.alpha.network_rate_bytes_per_sec > 0 ||
                m->cfg.top.alpha.compute_rate_bytes_per_sec > 0 ||
                m->cfg.top.alpha.output_ratio > 0);
    const ta_estimate *estimates[] = {&e->input, &e->network, &e->compute, &e->gamma};
    for (unsigned i = 0; i < 4; ++i) {
        const ta_estimate *s = estimates[i];
        uint64_t age = s->updated_ns ? now - s->updated_ns : 0;
        fprintf(fp, ",%.9g,%llu,%llu,%u", s->samples ? s->value : NAN, (unsigned long long)age,
                (unsigned long long)s->samples,
                s->ready && age <= m->cfg.freshness_seconds * TA_NS);
    }
    for (unsigned p = 0; p < m->cfg.nphases; ++p)
        fprintf(fp, ",%llu,%llu", (unsigned long long)v->phase_input[p],
                (unsigned long long)v->phase_selected[p]);
    for (unsigned i = 0; i < m->cfg.workers; ++i)
        fprintf(fp, ",%llu,%llu", (unsigned long long)v->lane_selected[i],
                (unsigned long long)v->lane_compute_ns[i]);
    fputc('\n', fp);
    fflush(fp);
#undef U
}
