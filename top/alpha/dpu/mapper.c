#include "runtime.h"
#include <math.h>
#include <stdlib.h>
#include <string.h>

static ta_counts totals(ta_mapper *m) {
    ta_counts sum = {0};
    for (unsigned i = 0; i < m->cfg.workers; ++i) {
        ta_counts v = ta_snapshot(&m->workers[i].obs);
        sum.lane_selected[i] = v.first_selected + v.second_selected;
        sum.lane_compute_ns[i] = v.compute_ns;
#define SUM(field) sum.field += v.field
        SUM(input);
        SUM(first_selected);
        SUM(second_selected);
        SUM(eliminated);
        SUM(compute_ns);
        SUM(output);
        SUM(resident);
        SUM(blocks);
        SUM(second_blocks);
        SUM(wait_ns);
        SUM(probe_bytes);
        SUM(input_delay_byte_ns);
        if (v.input_max_delay_ns > sum.input_max_delay_ns)
            sum.input_max_delay_ns = v.input_max_delay_ns;
#undef SUM
        for (unsigned p = 0; p < m->cfg.nphases; ++p) {
            sum.phase_input[p] += v.phase_input[p];
            sum.phase_selected[p] += v.phase_selected[p];
        }
    }
    return sum;
}

static void check_deadline(ta_mapper *m) {
    if (ta_now() > m->deadline || atomic_load(&ta_stopped))
        ta_die("Mapper interrupted or drain timed out");
}

int ta_mapper_run(ta_config *cfg) {
    ta_mapper *m = calloc(1, sizeof(*m));
    if (!m)
        ta_die("Mapper allocation failed");
    m->cfg = *cfg;
    m->deadline = ta_now() + 60 * TA_NS;
    aggregator_array_config_t ac = cfg->top.dpu_mapper_aggr_config;
    ac.nrows = (int)cfg->workers;
    ac.ncols = 1;
    m->aggregators = aggregator_array_init(&ac);
    if (!m->aggregators)
        ta_die("Aggregator initialization failed");
    atomic_init(&m->alpha_scaled, (unsigned)llround(cfg->alpha * 1000000));
    m->network = ta_network_open(&m->cfg, false, NULL, NULL);
    ta_message message = ta_msg(cfg, TA_WARMUP);
    ta_send_wait(m, &message, NULL);
    for (;;) {
        ta_network_sample warmup = ta_network_snapshot(m->network);
        if (!warmup.pending_blocks && warmup.occupancy == 0)
            break;
        check_deadline(m);
        ta_sleep(100000);
    }
    m->input = ta_input_open(&m->cfg, false);
    message = ta_msg(cfg, TA_READY);
    ta_input_send(m->input, &message);
    while (!ta_input_poll(m->input, &message)) {
        check_deadline(m);
        ta_sleep(10000);
    }
    if (message.type != TA_HELLO)
        ta_die("Expected source start");
    m->cfg.start_realtime_ns = message.start_ns;
    m->start = ta_start_monotonic(message.start_ns);
    m->deadline = m->start + cfg->duration_ns + (uint64_t)cfg->drain_seconds * TA_NS;
    ta_send_wait(m, &message, NULL);
    message = ta_msg(cfg, TA_READY);
    ta_input_send(m->input, &message);

    FILE *trace = ta_trace_file(cfg, "mapper.csv"),
         *events = ta_trace_file(cfg, "mapper-events.csv");
    fprintf(events, "timestamp_realtime_ns,elapsed_ns,event,phase,value\n");
    ta_event(events, m->start, "scheduled_start", 0, m->cfg.start_realtime_ns);
    for (unsigned i = 0; i < cfg->workers; ++i) {
        ta_worker *w = &m->workers[i];
        w->mapper = m;
        w->id = i;
        pthread_mutex_init(&w->lock, NULL);
        pthread_cond_init(&w->cond, NULL);
        pthread_mutex_init(&w->obs.lock, NULL);
        w->output = malloc(cfg->block_bytes);
        w->dump = malloc(cfg->block_bytes);
        if (!w->output || !w->dump || pthread_create(&w->thread, NULL, ta_worker_run, w))
            ta_die("Worker initialization failed");
    }
    ta_estimator est;
    ta_estimator_init(&est, cfg);
    ta_counts v = {0};
    ta_network_sample net = ta_network_snapshot(m->network);
    ta_mapper_trace(trace, true, m, &v, 0, &net, &est, m->start, 0);
    uint64_t last_progress = m->start, last_admitted = 0, last_completed = 0;
    uint64_t next_trace = m->start, next_control = m->start, admitted = 0, sequence = 0;
    unsigned old_phase = UINT32_MAX, old_cycle = UINT32_MAX, input_phase = UINT32_MAX;
    ta_message slots[TA_SLOTS] = {0};
    bool ready[TA_SLOTS] = {0}, owned[TA_SLOTS] = {0};
    bool ended = false, sent_end = false;
    while (true) {
        check_deadline(m);
        uint64_t now = ta_now();
        if (now < m->start) {
            ta_sleep(100000);
            continue;
        }
        unsigned cycle, phase = ta_phase_at(cfg, now - m->start, &cycle);
        if (phase != old_phase || cycle != old_cycle) {
            ta_network_rate(m->network, cfg->phases[phase].network_bps);
            ta_event(events, m->start, "network_rate_requested", phase,
                     cfg->phases[phase].network_bps);
            old_phase = phase;
            old_cycle = cycle;
        }
        if (!ended && ta_input_poll(m->input, &message)) {
            if (message.type == TA_BLOCK) {
                unsigned s = message.slot;
                if (owned[s] || message.lane != message.sequence % cfg->workers || !message.count)
                    ta_die("Invalid input ordering or slot ownership");
                slots[s] = message;
                ready[s] = owned[s] = true;
                admitted += (uint64_t)message.count * sizeof(kv_pair_t);
            } else if (message.type == TA_END) {
                if (message.sequence != sequence)
                    ta_die("Input ended with missing blocks");
                ended = true;
                for (unsigned i = 0; i < cfg->workers; ++i) {
                    ta_worker *w = &m->workers[i];
                    pthread_mutex_lock(&w->lock);
                    w->end = true;
                    pthread_cond_signal(&w->cond);
                    pthread_mutex_unlock(&w->lock);
                }
                ta_event(events, m->start, "input_end", phase, admitted);
            } else
                ta_die("Unexpected mapper input message %u", message.type);
        }
        /* DMA may complete out of order. Preserve source order per lane. */
        bool progress;
        do {
            progress = false;
            for (unsigned s = 0; s < cfg->slots; ++s)
                if (ready[s] && slots[s].sequence == sequence) {
                    if (slots[s].phase != input_phase) {
                        input_phase = slots[s].phase;
                        ta_event(events, m->start, "input_phase_dispatched", input_phase,
                                 slots[s].sequence);
                    }
                    ta_worker *w = &m->workers[slots[s].lane];
                    pthread_mutex_lock(&w->lock);
                    if (w->count == TA_SLOTS)
                        ta_die("Worker queue overflow");
                    w->queue[(w->head + w->count++) % TA_SLOTS] = slots[s];
                    pthread_cond_signal(&w->cond);
                    pthread_mutex_unlock(&w->lock);
                    ready[s] = false;
                    ++sequence;
                    progress = true;
                    break;
                }
        } while (progress);
        for (unsigned s = 0; s < cfg->slots; ++s)
            if (atomic_exchange(&m->released[s], false)) {
                if (!owned[s])
                    ta_die("Unexpected released slot");
                message = slots[s];
                message.type = TA_FREE;
                ta_input_send(m->input, &message);
                owned[s] = false;
            }
        now = ta_now();
        net = ta_network_snapshot(m->network);
        if (admitted != last_admitted || net.completed != last_completed) {
            last_progress = now;
            last_admitted = admitted;
            last_completed = net.completed;
        }
        bool outstanding = false;
        for (unsigned s = 0; s < cfg->slots; s++)
            outstanding |= owned[s];
        if (cfg->top.watchdog.stall_timeout_ms && (outstanding || net.occupancy > 0) &&
            now - last_progress > (uint64_t)cfg->top.watchdog.stall_timeout_ms * 1000000)
            ta_die("Progress watchdog expired");
        if (cfg->top.trace.enable && now >= next_control) {
            v = totals(m);
            ta_estimator_tick(&est, cfg, &v, admitted, &net, now);
            atomic_store(&m->alpha_scaled, (unsigned)llround(est.alpha * 1000000));
            next_control = now + (uint64_t)cfg->control_ms * 1000000;
        }
        bool finished = ended && atomic_load(&m->finished) == cfg->workers;
        if (finished && !sent_end && !net.pending_blocks && net.occupancy == 0) {
            message = ta_msg(cfg, TA_END);
            ta_send_wait(m, &message, NULL);
            sent_end = true;
            net = ta_network_snapshot(m->network);
        }
        bool done = sent_end && !net.pending_blocks && net.occupancy == 0;
        if (now >= next_trace || done) {
            v = totals(m);
            ta_mapper_trace(trace, false, m, &v, admitted, &net, &est, now, phase);
            next_trace = now + (uint64_t)cfg->interval_ms * 1000000;
        }
        if (done)
            break;
        ta_sleep(10000);
    }
    for (unsigned i = 0; i < cfg->workers; ++i)
        pthread_join(m->workers[i].thread, NULL);
    v = totals(m);
    net = ta_network_snapshot(m->network);
    if (v.input != admitted || v.input != v.eliminated + v.output || v.resident ||
        v.first_selected + v.second_selected > v.input || net.completed != v.output)
        ta_die("Final byte conservation failed");
    ta_event(events, m->start, "completed", 0, admitted);
    FILE *summary = ta_file(cfg, "mapper-summary.json");
    fprintf(summary,
            "{\"input_bytes\":%llu,\"selected_bytes\":%llu,\"eliminated_bytes\":%llu,\"output_"
            "bytes\":%llu,\"completed_bytes\":%llu,\"mean_input_delay_seconds\":%.12Lg,"
            "\"max_input_delay_ns\":%llu,\"compute_ns\":%llu,\"status\":\"pass\"}\n",
            (unsigned long long)v.input, (unsigned long long)(v.first_selected + v.second_selected),
            (unsigned long long)v.eliminated, (unsigned long long)v.output,
            (unsigned long long)net.completed,
            v.input ? v.input_delay_byte_ns / v.input / TA_NS : 0,
            (unsigned long long)v.input_max_delay_ns, (unsigned long long)v.compute_ns);
    fclose(summary);
    fclose(trace);
    fclose(events);
    ta_network_close(m->network);
    message = ta_msg(cfg, TA_DONE);
    message.sequence = admitted;
    ta_input_send(m->input, &message);
    ta_input_close(m->input);
    for (unsigned i = 0; i < cfg->workers; ++i) {
        ta_worker *w = &m->workers[i];
        free(w->output);
        free(w->dump);
        pthread_mutex_destroy(&w->lock);
        pthread_cond_destroy(&w->cond);
        pthread_mutex_destroy(&w->obs.lock);
    }
    aggregator_array_destroy(&m->aggregators);
    free(m);
    return 0;
}
