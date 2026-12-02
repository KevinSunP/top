#include "common/transport.h"
#include <stdlib.h>
#include <math.h>
#include <string.h>

enum slot_state { FREE, GENERATE, READY, SENT };
typedef struct {
    ta_config *cfg;
    ta_input *io;
    ta_generator generators[TA_PHASES][TA_WORKERS];
    atomic_int state[TA_SLOTS];
    ta_message messages[TA_SLOTS];
    pthread_mutex_t lock;
    pthread_cond_t cond;
    unsigned jobs[TA_SLOTS], head, count;
    bool stop;
    atomic_uint_fast64_t produced;
    uint64_t input_checksum;
} source;
static void *produce(void *arg) {
    source *s = arg;
    for (;;) {
        pthread_mutex_lock(&s->lock);
        while (!s->count && !s->stop)
            pthread_cond_wait(&s->cond, &s->lock);
        if (!s->count && s->stop) {
            pthread_mutex_unlock(&s->lock);
            return NULL;
        }
        unsigned slot = s->jobs[s->head];
        s->head = (s->head + 1) % TA_SLOTS;
        --s->count;
        pthread_mutex_unlock(&s->lock);
        ta_message *m = &s->messages[slot];
        kv_stream_generate(&s->generators[m->phase][m->lane], ta_input_buffer(s->io, slot),
                           m->count, s->cfg->fixed_values);
        const kv_pair_t *data = ta_input_buffer(s->io, slot);
        for (unsigned i = 0; i < m->count; i++) {
            uint64_t word;
            memcpy(&word, data + i, sizeof(word));
            s->input_checksum = (s->input_checksum ^ word) * UINT64_C(1099511628211);
        }
        atomic_fetch_add(&s->produced, m->count * sizeof(kv_pair_t));
        atomic_store(&s->state[slot], READY);
    }
}
static ta_message receive_wait(ta_input *io) {
    ta_message m;
    uint64_t deadline = ta_now() + 60 * TA_NS;
    while (!ta_input_poll(io, &m)) {
        if (ta_now() > deadline || atomic_load(&ta_stopped))
            ta_die("Input handshake timed out");
        ta_sleep(10000);
    }
    return m;
}
int main(int argc, char **argv) {
    if (argc != 2) {
        fprintf(stderr, "usage: top_alpha_host CONFIG\n");
        return 2;
    }
    ta_config cfg;
    if (ta_config_read(argv[1], &cfg))
        return 2;
    ta_signals();
    ta_config_record(&cfg);
    source *s = calloc(1, sizeof(*s));
    if (!s)
        ta_die("Source allocation failed");
    s->cfg = &cfg;
    s->input_checksum = UINT64_C(14695981039346656037);
    pthread_mutex_init(&s->lock, NULL);
    pthread_cond_init(&s->cond, NULL);
    for (unsigned p = 0; p < cfg.nphases; p++)
        for (unsigned l = 0; l < cfg.workers; l++)
            if (kv_stream_init(&s->generators[p][l], cfg.phases[p].keys, cfg.phases[p].zipf,
                               cfg.phases[p].seed, l) ||
                kv_stream_configure_order(&s->generators[p][l], cfg.top.input.uniform_mode == 1,
                                          (unsigned)cfg.top.input.order_mode))
                ta_die("Generator preparation failed");
    s->io = ta_input_open(&cfg, true);
    ta_message reply = receive_wait(s->io);
    if (reply.type != TA_READY)
        ta_die("Expected mapper ready");
    if (!cfg.start_realtime_ns)
        cfg.start_realtime_ns = ta_realtime() + 2 * TA_NS;
    uint64_t start = ta_start_monotonic(cfg.start_realtime_ns);
    ta_message hello = ta_msg(&cfg, TA_HELLO);
    hello.start_ns = cfg.start_realtime_ns;
    ta_input_send(s->io, &hello);
    reply = receive_wait(s->io);
    if (reply.type != TA_READY)
        ta_die("Expected start acknowledgment");
    FILE *trace = ta_trace_file(&cfg, "host.csv"), *events = ta_trace_file(&cfg, "host-events.csv"),
         *capture = cfg.capture ? ta_file(&cfg, "input.bin") : NULL;
    fprintf(events, "timestamp_realtime_ns,elapsed_ns,event,phase,value\n");
    fprintf(
        trace,
        "timestamp_realtime_ns,timestamp_monotonic_ns,elapsed_ns,phase,cycle,input_"
        "target_bps,input_unlimited,produced_bytes,offered_bytes,submitted_bytes,completed_bytes,"
        "requested_bytes,pacing_wait_ns,backpressure_wait_ns,generator_wait_ns,released_bytes,"
        "unsubmitted_bytes,trace_total_bytes\n");
    pthread_t thread;
    if (pthread_create(&thread, NULL, produce, s))
        ta_die("Generator thread failed");
    ta_pacer pacer;
    ta_pacer_init(&pacer, cfg.phases[0].input_bps,
                  cfg.top.host_input.rate_limit_burst_bytes
                      ? cfg.top.host_input.rate_limit_burst_bytes
                      : cfg.block_bytes,
                  start);
    uint64_t offered = 0, submitted = 0, completed = 0, sequence = 0, next_submit = 0;
    uint64_t pace_ns = 0, backpressure_ns = 0, generator_ns = 0, previous = start,
             next_trace = start;
    long double requested = 0;
    unsigned old_phase = UINT32_MAX, old_cycle = UINT32_MAX;
    bool ended = false, done = false;
    uint64_t end = start + cfg.duration_ns, deadline = end + (uint64_t)cfg.drain_seconds * TA_NS;
    ta_event(events, start, "scheduled_start", 0, cfg.start_realtime_ns);
    while (!done) {
        uint64_t now = ta_now();
        if (now > deadline || atomic_load(&ta_stopped))
            ta_die("Host interrupted or drain timed out");
        ta_message m;
        while (ta_input_poll(s->io, &m)) {
            if (m.type == TA_FREE) {
                if (atomic_load(&s->state[m.slot]) != SENT ||
                    s->messages[m.slot].sequence != m.sequence)
                    ta_die("Invalid input credit");
                completed += s->messages[m.slot].count * sizeof(kv_pair_t);
                atomic_store(&s->state[m.slot], FREE);
            } else if (m.type == TA_DONE) {
                if (!ended || m.sequence != submitted)
                    ta_die("Mapper input total mismatch");
                done = true;
                break;
            } else
                ta_die("Unexpected host message %u", m.type);
        }
        if (now < start) {
            ta_sleep(100000);
            continue;
        }
        unsigned cycle, phase = ta_phase_at(&cfg, now - start, &cycle);
        if (phase != old_phase || cycle != old_cycle) {
            ta_pacer_rate(&pacer, cfg.phases[phase].input_bps, now);
            ta_event(events, start, "source_phase", phase, cycle);
            old_phase = phase;
            old_cycle = cycle;
        }
        /* Integrate the requested schedule, including phase boundaries. */
        uint64_t until = now < end ? now : end;
        while (previous < until) {
            unsigned pc, pp = ta_phase_at(&cfg, previous - start, &pc);
            uint64_t boundary = start + (uint64_t)pc * (cfg.duration_ns / cfg.cycles);
            for (unsigned j = 0; j <= pp; j++)
                boundary += cfg.phases[j].duration_ns;
            uint64_t stop = until < boundary ? until : boundary;
            if (cfg.phases[pp].input_bps != UINT64_MAX)
                requested += (long double)(stop - previous) * cfg.phases[pp].input_bps / TA_NS;
            else
                requested = NAN;
            previous = stop;
        }
        bool progress = false;
        for (unsigned slot = 0; slot < cfg.slots; slot++)
            if (atomic_load(&s->state[slot]) == READY &&
                s->messages[slot].sequence == next_submit) {
                ta_input_send(s->io, &s->messages[slot]);
                if (capture && fwrite(ta_input_buffer(s->io, slot), sizeof(kv_pair_t),
                                      s->messages[slot].count, capture) != s->messages[slot].count)
                    ta_die("Input capture failed");
                submitted += s->messages[slot].count * sizeof(kv_pair_t);
                ++next_submit;
                atomic_store(&s->state[slot], SENT);
                progress = true;
                break;
            }
        unsigned data_phase = phase, block_bytes = cfg.block_bytes;
        uint64_t release_ns = 0;
        bool remaining = cfg.fixed_trace
                             ? ta_schedule_next(&cfg, offered, &data_phase, &block_bytes, &release_ns)
                             : now < end;
        if (remaining) {
            unsigned slot = 0;
            while (slot < cfg.slots && atomic_load(&s->state[slot]) != FREE)
                ++slot;
            if (slot < cfg.slots) {
                uint64_t wait = cfg.fixed_trace
                                    ? (now - start < release_ns ? release_ns - (now - start) : 0)
                                    : ta_pacer_wait(&pacer, block_bytes, now);
                if (!wait) {
                    m = ta_msg(&cfg, TA_BLOCK);
                    m.slot = slot;
                    m.phase = data_phase;
                    m.sequence = sequence++;
                    m.lane = (unsigned)(m.sequence % cfg.workers);
                    m.count = block_bytes / sizeof(kv_pair_t);
                    m.release_elapsed_ns = cfg.fixed_trace ? release_ns : now - start;
                    s->messages[slot] = m;
                    atomic_store(&s->state[slot], GENERATE);
                    pthread_mutex_lock(&s->lock);
                    s->jobs[(s->head + s->count++) % TA_SLOTS] = slot;
                    pthread_cond_signal(&s->cond);
                    pthread_mutex_unlock(&s->lock);
                    offered += block_bytes;
                    progress = true;
                }
            }
        } else if (!ended && completed == offered && now >= end) {
            m = ta_msg(&cfg, TA_END);
            m.sequence = sequence;
            ta_input_send(s->io, &m);
            ended = true;
            ta_event(events, start, "source_drained", phase, submitted);
        }
        if (now >= next_trace || done) {
            uint64_t released = cfg.fixed_trace ? ta_schedule_released(&cfg, now - start) : offered;
            if (cfg.fixed_trace && (submitted > released || offered > released))
                ta_die("Input dispatched before its trace release time");
            fprintf(trace,
                    "%llu,%llu,%llu,%u,%u,%llu,%u,%llu,%llu,%llu,%llu,%.0Lf,%llu,%llu,%llu,%llu,%llu,%llu\n",
                    (unsigned long long)ta_realtime(), (unsigned long long)now,
                    (unsigned long long)(now - start), phase, cycle,
                    (unsigned long long)(now < end && cfg.phases[phase].input_bps != UINT64_MAX
                                             ? cfg.phases[phase].input_bps
                                             : 0),
                    now < end && cfg.phases[phase].input_bps == UINT64_MAX,
                    (unsigned long long)atomic_load(&s->produced), (unsigned long long)offered,
                    (unsigned long long)submitted, (unsigned long long)completed, requested,
                    (unsigned long long)pace_ns, (unsigned long long)backpressure_ns,
                    (unsigned long long)generator_ns, (unsigned long long)released,
                    (unsigned long long)(released - submitted),
                    (unsigned long long)cfg.trace_total_bytes);
            fflush(trace);
            next_trace = now + (uint64_t)cfg.interval_ms * 1000000;
        }
        if (!progress && !done) {
            bool free_slot = false, generating = false;
            for (unsigned i = 0; i < cfg.slots; i++) {
                int st = atomic_load(&s->state[i]);
                free_slot |= st == FREE;
                generating |= st == GENERATE;
            }
            uint64_t t = ta_now();
            ta_sleep(50000);
            uint64_t waited = ta_now() - t;
            if (!free_slot)
                backpressure_ns += waited;
            else if (generating)
                generator_ns += waited;
            else
                pace_ns += waited;
        }
    }
    pthread_mutex_lock(&s->lock);
    s->stop = true;
    pthread_cond_signal(&s->cond);
    pthread_mutex_unlock(&s->lock);
    pthread_join(thread, NULL);
    ta_event(events, start, "completed", 0, submitted);
    FILE *summary = ta_file(&cfg, "host-summary.json");
    fprintf(summary,
            "{\"input_bytes\":%llu,\"completed_bytes\":%llu,\"start_realtime_ns\":%llu,"
            "\"elapsed_ns\":%llu,\"trace_total_bytes\":%llu,\"input_checksum\":\"%016llx\",\"status\":"
            "\"pass\"}\n",
            (unsigned long long)submitted, (unsigned long long)completed,
            (unsigned long long)cfg.start_realtime_ns, (unsigned long long)(ta_now() - start),
            (unsigned long long)cfg.trace_total_bytes, (unsigned long long)s->input_checksum);
    fclose(summary);
    fclose(trace);
    fclose(events);
    if (capture)
        fclose(capture);
    ta_input_close(s->io);
    for (unsigned p = 0; p < cfg.nphases; p++)
        for (unsigned l = 0; l < cfg.workers; l++)
            kv_stream_destroy(&s->generators[p][l]);
    pthread_cond_destroy(&s->cond);
    pthread_mutex_destroy(&s->lock);
    free(s);
    ta_config_free(&cfg);
    return 0;
}
