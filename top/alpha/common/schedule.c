#include "alpha.h"

void ta_schedule_init(ta_config *c) {
    if (!c->fixed_trace)
        return;
    for (unsigned i = 0; i < c->nphases; i++) {
        const ta_phase *p = &c->phases[i];
        if (p->input_bps == UINT64_MAX)
            ta_die("fixed_trace requires finite input rates");
        __uint128_t bytes = (__uint128_t)p->input_bps * p->duration_ns / TA_NS;
        bytes -= bytes % sizeof(kv_pair_t);
        if (bytes > UINT64_MAX - c->trace_period_bytes)
            ta_die("Trace volume overflow");
        c->trace_phase_bytes[i] = (uint64_t)bytes;
        c->trace_period_bytes += (uint64_t)bytes;
    }
    if (c->trace_period_bytes > UINT64_MAX / c->cycles)
        ta_die("Trace volume overflow");
    c->trace_total_bytes = c->trace_period_bytes * c->cycles;
}

uint64_t ta_schedule_released(const ta_config *c, uint64_t elapsed) {
    if (elapsed >= c->duration_ns)
        return c->trace_total_bytes;
    uint64_t period = c->duration_ns / c->cycles;
    uint64_t total = (elapsed / period) * c->trace_period_bytes;
    elapsed %= period;
    for (unsigned i = 0; i < c->nphases; i++) {
        const ta_phase *p = &c->phases[i];
        if (elapsed >= p->duration_ns) {
            total += c->trace_phase_bytes[i];
            elapsed -= p->duration_ns;
            continue;
        }
        uint64_t bytes = (uint64_t)((__uint128_t)p->input_bps * elapsed / TA_NS);
        if (bytes >= c->trace_phase_bytes[i])
            return total + c->trace_phase_bytes[i];
        return total + bytes / c->block_bytes * c->block_bytes;
    }
    return total;
}

bool ta_schedule_next(const ta_config *c, uint64_t offset, unsigned *phase,
                      unsigned *bytes, uint64_t *release_ns) {
    if (offset >= c->trace_total_bytes)
        return false;
    uint64_t start = (offset / c->trace_period_bytes) * (c->duration_ns / c->cycles);
    offset %= c->trace_period_bytes;
    for (unsigned i = 0; i < c->nphases; i++) {
        if (offset >= c->trace_phase_bytes[i]) {
            offset -= c->trace_phase_bytes[i];
            start += c->phases[i].duration_ns;
            continue;
        }
        uint64_t remain = c->trace_phase_bytes[i] - offset;
        *phase = i;
        *bytes = remain < c->block_bytes ? (unsigned)remain : c->block_bytes;
        uint64_t rate = c->phases[i].input_bps;
        *release_ns = start + (uint64_t)(((__uint128_t)(offset + *bytes) * TA_NS + rate - 1) / rate);
        return true;
    }
    ta_die("Trace cursor is outside its schedule");
    return false;
}
