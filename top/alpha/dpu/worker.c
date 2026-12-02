#include "runtime.h"
#include <errno.h>
#include <limits.h>
#include <math.h>
#include <string.h>

void ta_send_wait(ta_mapper *m, const ta_message *message, const kv_pair_t *data) {
    for (;;) {
        if (ta_now() > m->deadline || atomic_load(&ta_stopped))
            ta_die("Mapper transport timed out");
        int rc = ta_network_send(m->network, message, data);
        if (!rc)
            return;
        if (rc != ENOSPC && rc != ENOMEM)
            ta_die("Network submission failed: %d", rc);
        ta_sleep(50000);
    }
}
static void flush(ta_worker *w) {
    if (!w->output_count)
        return;
    ta_message out = ta_msg(&w->mapper->cfg, TA_BLOCK);
    out.lane = w->id;
    out.count = w->output_count;
    out.sequence = w->sequence++;
    ta_send_wait(w->mapper, &out, w->output);
    w->output_count = 0;
}
static void append(ta_worker *w, const kv_pair_t *data, unsigned count) {
    unsigned capacity = w->mapper->cfg.block_bytes / sizeof(kv_pair_t);
    while (count) {
        unsigned take = count < capacity - w->output_count ? count : capacity - w->output_count;
        memcpy(w->output + w->output_count, data, take * sizeof(kv_pair_t));
        data += take;
        count -= take;
        w->output_count += take;
        if (w->output_count == capacity)
            flush(w);
    }
}
void *ta_worker_run(void *arg) {
    ta_worker *w = arg;
    ta_mapper *m = w->mapper;
    ta_config *c = &m->cfg;
    if (c->cpu_base != UINT_MAX)
        ta_pin((int)(c->cpu_base + w->id));
    for (;;) {
        pthread_mutex_lock(&w->lock);
        while (!w->count && !w->end)
            pthread_cond_wait(&w->cond, &w->lock);
        if (!w->count && w->end) {
            pthread_mutex_unlock(&w->lock);
            break;
        }
        ta_message in = w->queue[w->head];
        w->head = (w->head + 1) % TA_SLOTS;
        --w->count;
        pthread_mutex_unlock(&w->lock);
        kv_pair_t *data = ta_input_buffer(m->input, in.slot);
        double alpha = (double)atomic_load(&m->alpha_scaled) / 1000000;
        unsigned selected = (unsigned)(alpha * in.count);
        bool probe = false;
        /* Sparse selection needs fresh observations before congestion can recover.
         * One complete block per control interval bounds exploration cost and
         * avoids estimating capacity from mostly bypass-copying work. */
        if (c->mode == TA_ACTIVE && selected < 128 &&
            ta_now() - w->last_probe >= (uint64_t)c->control_ms * 1000000) {
            alpha = 1;
            selected = in.count;
            w->last_probe = ta_now();
            probe = true;
        }
        unsigned bypass = in.count - selected;
        aggregator_observation_t first = {0}, second = {0};
        uint64_t t = ta_now();
        int remainder = aggregator_array_insert_observed(m->aggregators, (int)w->id, 0, data,
                                                         (int)in.count, alpha, &first);
        uint64_t compute = selected ? ta_now() - t : 0;
        int returned = remainder - (int)bypass;
        if (returned < 0)
            ta_die("Aggregator packing contract violated");
        unsigned supplemental = 0;
        if (c->mode == TA_PASSIVE && bypass &&
            ta_network_snapshot(m->network).occupancy >= c->watermark) {
            supplemental = bypass;
            t = ta_now();
            int r = aggregator_array_insert_observed(m->aggregators, (int)w->id, 0, data + returned,
                                                     (int)bypass, 1, &second);
            compute += ta_now() - t;
            remainder = returned + r;
        }
        int64_t resident = (int64_t)w->resident + first.resident_delta + second.resident_delta;
        if (resident < 0 || first.eliminated < 0 || second.eliminated < 0)
            ta_die("Invalid aggregation accounting");
        w->resident = (uint64_t)resident;
        ta_counts delta = {.input = in.count * sizeof(kv_pair_t),
                           .first_selected = selected * sizeof(kv_pair_t),
                           .second_selected = supplemental * sizeof(kv_pair_t),
                           .eliminated =
                               (uint64_t)(first.eliminated + second.eliminated) * sizeof(kv_pair_t),
                           .compute_ns = compute,
                           .output = (uint64_t)remainder * sizeof(kv_pair_t),
                           .resident = w->resident * sizeof(kv_pair_t),
                           .blocks = 1,
                           .second_blocks = supplemental != 0,
                           .probe_bytes = probe ? selected * sizeof(kv_pair_t) : 0};
        uint64_t elapsed = ta_now() - m->start;
        uint64_t delay = elapsed > in.release_elapsed_ns ? elapsed - in.release_elapsed_ns : 0;
        delta.input_delay_byte_ns = (long double)delay * delta.input;
        delta.input_max_delay_ns = delay;
        ta_observe(&w->obs, &delta, in.phase);
        t = ta_now();
        append(w, data, (unsigned)remainder);
        pthread_mutex_lock(&w->obs.lock);
        w->obs.counts.wait_ns += ta_now() - t;
        pthread_mutex_unlock(&w->obs.lock);
        atomic_store(&m->released[in.slot], true);
    }
    int count;
    while ((count = aggregator_array_dump(m->aggregators, (int)w->id, 0, w->dump,
                                          (int)(c->block_bytes / sizeof(kv_pair_t)))) > 0) {
        if ((uint64_t)count > w->resident)
            ta_die("Resident accounting mismatch");
        w->resident -= (uint64_t)count;
        pthread_mutex_lock(&w->obs.lock);
        w->obs.counts.output += (uint64_t)count * sizeof(kv_pair_t);
        w->obs.counts.resident = w->resident * sizeof(kv_pair_t);
        pthread_mutex_unlock(&w->obs.lock);
        append(w, w->dump, (unsigned)count);
    }
    flush(w);
    atomic_fetch_add(&m->finished, 1);
    return NULL;
}
