#ifndef TOP_ACTUAL_ALPHA_H
#define TOP_ACTUAL_ALPHA_H

#include <math.h>
#include <stdbool.h>
#include <stdint.h>

typedef struct actual_alpha {
    uint64_t input, selected;
    double value, ewma;
    bool valid, seeded;
} actual_alpha_t;

/* Coherent cumulative counters give an input-weighted ratio per sample.
 * Idle windows have no ratio and leave the last EWMA unchanged. */
static inline void
actual_alpha_sample(actual_alpha_t *state, uint64_t input, uint64_t selected,
    double weight)
{
    state->valid = input > state->input && selected >= state->selected &&
        selected - state->selected <= input - state->input;
    state->value = state->valid
        ? (double)(selected - state->selected) / (double)(input - state->input) : NAN;
    if(state->valid) {
        state->ewma = state->seeded
            ? state->ewma + weight * (state->value - state->ewma) : state->value;
        state->seeded = true;
    }
    state->input = input;
    state->selected = selected;
}

#endif
