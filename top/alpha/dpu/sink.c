#include "runtime.h"
#include <stdlib.h>

typedef struct {
    pthread_mutex_t lock;
    const ta_config *cfg;
    uint64_t bytes, blocks, sequence[TA_WORKERS], start, end;
    bool ended;
    FILE *capture;
} sink_state;

static void receive_block(const ta_message *m, const kv_pair_t *data, void *arg) {
    sink_state *s = arg;
    pthread_mutex_lock(&s->lock);
    if (s->ended)
        ta_die("Data after sink END");
    if (m->type == TA_HELLO)
        s->start = ta_start_monotonic(m->start_ns);
    else if (m->type == TA_BLOCK) {
        if (!s->start || m->sequence != s->sequence[m->lane]++)
            ta_die("Sink sequence mismatch");
        s->bytes += (uint64_t)m->count * sizeof(kv_pair_t);
        ++s->blocks;
        if (s->capture && fwrite(data, sizeof(kv_pair_t), m->count, s->capture) != m->count)
            ta_die("Output capture failed");
    } else if (m->type == TA_END) {
        s->end = ta_now();
        s->ended = true;
    } else if (m->type != TA_WARMUP)
        ta_die("Unexpected sink message");
    pthread_mutex_unlock(&s->lock);
}

int ta_sink_run(ta_config *cfg) {
    sink_state s = {.cfg = cfg};
    pthread_mutex_init(&s.lock, NULL);
    s.capture = cfg->capture ? ta_file(cfg, "output.bin") : NULL;
    FILE *trace = ta_trace_file(cfg, "sink.csv");
    fprintf(
        trace,
        "timestamp_realtime_ns,timestamp_monotonic_ns,elapsed_ns,received_bytes,received_blocks\n");
    ta_network *network = ta_network_open(cfg, true, receive_block, &s);
    uint64_t deadline = ta_now() + 60 * TA_NS, next_trace = 0;
    for (;;) {
        uint64_t now = ta_now();
        pthread_mutex_lock(&s.lock);
        if (s.start)
            deadline = s.start + cfg->duration_ns + (uint64_t)cfg->drain_seconds * TA_NS;
        bool ended = s.ended;
        if (s.start && now >= s.start && (now >= next_trace || ended)) {
            fprintf(trace, "%llu,%llu,%llu,%llu,%llu\n", (unsigned long long)ta_realtime(),
                    (unsigned long long)now, (unsigned long long)(now - s.start),
                    (unsigned long long)s.bytes, (unsigned long long)s.blocks);
            fflush(trace);
            next_trace = now + (uint64_t)cfg->interval_ms * 1000000;
        }
        pthread_mutex_unlock(&s.lock);
        if (ended)
            break;
        if (now > deadline || atomic_load(&ta_stopped))
            ta_die("Sink interrupted or drain timed out");
        ta_sleep(100000);
    }
    ta_network_close(network);
    FILE *summary = ta_file(cfg, "sink-summary.json");
    fprintf(summary, "{\"received_bytes\":%llu,\"received_blocks\":%llu,\"delivery_elapsed_ns\":%llu,\"status\":\"pass\"}\n",
            (unsigned long long)s.bytes, (unsigned long long)s.blocks,
            (unsigned long long)(s.end - s.start));
    fclose(summary);
    fclose(trace);
    if (s.capture)
        fclose(s.capture);
    pthread_mutex_destroy(&s.lock);
    return 0;
}
