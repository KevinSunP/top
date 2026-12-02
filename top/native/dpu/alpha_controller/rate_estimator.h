#ifndef TOP_RATE_ESTIMATOR_H
#define TOP_RATE_ESTIMATOR_H

#include <stdbool.h>
#include <stdint.h>

/*
 * Runtime estimation of the quantities the alpha controller needs.
 *
 * The controller is part of the system, not of any experiment.  It therefore
 * must not be handed the network rate, the input rate, the DPU compute rate or
 * the combine shrink ratio as configuration: a rate limiter is something a
 * person imposes to create a controlled condition, and the running system
 * cannot know it is there.  An algorithm fed those numbers would be steered by
 * the experiment instead of by the machine it is running on.  Everything here
 * is observed from counters the data path already maintains.
 *
 * All of these are fed from the scheduler tick on one thread.  Nothing here
 * takes a lock; the counters it reads are atomic, the arithmetic is not
 * shared.
 */

/* ---------------------------------------------------------------------------
 * Rates
 *
 * rate = delta(total) / delta(busy_ns)
 *
 * Dividing by busy time rather than wall time is what makes this a capacity
 * and not a utilisation.  A sender that had nothing to send for half a window
 * did not thereby become half as fast.  The caller decides what "busy" means
 * for its stage:
 *
 *   network  busy = wall time minus the time the TX scheduler had an empty
 *                   queue.  Time spent blocked on credits or on a rate
 *                   limiter is busy: the stage was trying, and the rate it
 *                   achieved while trying is exactly the capacity in force.
 *                   This is how a limiter gets accounted for without its
 *                   configured value ever being read.
 *   compute  busy = wall time minus the time workers spent with nothing to
                   process.  Not the time spent inside the aggregator: that
                   would measure the hash table rather than the stage, and
                   multiplying it up by the worker count assumes a duty cycle
                   nobody has measured.  Excluding only idleness gives the
                   rate the DPU actually sustains while it has work.
 *   input    busy = wall time.  An arrival rate is defined over wall time;
 *                   passing wall time here makes the busy fraction 1 and the
 *                   gate below a no-op, which is the intent.
 * ------------------------------------------------------------------------- */

typedef struct rate_estimator {
    /* Configuration */
    double   ewma_weight;
    double   busy_threshold;  /* min busy fraction for a window to count */
    uint32_t min_samples;     /* qualifying windows before the estimate is used */
    double   ceiling;         /* clamp, 0 = unbounded */

    /* Previous observation */
    uint64_t last_total;
    uint64_t last_busy_ns;
    uint64_t last_wall_ns;
    bool     primed;
    bool     accept_zero;    /* Arrival-rate observations include empty windows. */

    /* State */
    double   estimate;
    uint32_t samples;
    uint32_t rejected;        /* windows that did not qualify, for the trace */
} rate_estimator_t;

/*
 * busy_threshold is a noise filter, not a saturation requirement: dividing by
 * busy time already handles a stage that was idle.  It only discards windows
 * so short on activity that the counter delta says more about sampling jitter
 * than about the machine.
 */
void rate_estimator_init(rate_estimator_t *est, double ewma_weight,
    double busy_threshold, uint32_t min_samples, double ceiling);

/*
 * Feed the cumulative counters for this tick.  Returns true when the window
 * qualified and the estimate moved.  The first call only primes the baseline.
 *
 * A window in which nothing happened at all is discarded rather than averaged
 * in as a zero.  Silence is not evidence that a stage is slow, and counting it
 * both drags the average down and consumes the first-sample seeding, so the
 * estimate would be declared usable while still being several times too low.
 */
bool rate_estimator_observe(rate_estimator_t *est, uint64_t total,
    uint64_t busy_ns, uint64_t wall_ns);

/* True once enough qualifying windows have been seen to trust the estimate. */
bool rate_estimator_ready(const rate_estimator_t *est);

/* The current estimate, or 0 when not ready.  Callers must check ready(). */
double rate_estimator_get(const rate_estimator_t *est);

/* ---------------------------------------------------------------------------
 * Ratios
 *
 * gamma is the fraction of what a mapper aggregator was given that comes back
 * out of it.  The worker knows what it put in, what came straight back, and
 * what was later dumped; what it cannot see is what is still held inside.
 * ------------------------------------------------------------------------- */

typedef struct ratio_estimator {
    uint64_t min_denominator;   /* a floor on volume, not the real gate */
    double   tolerance;         /* relative change that still counts as stable */
    uint32_t required_stable;   /* consecutive stable windows before trusting */

    double   estimate;
    double   previous;
    uint32_t stable;
    bool     ready;
} ratio_estimator_t;

void ratio_estimator_init(ratio_estimator_t *est, uint64_t min_denominator,
    double tolerance, uint32_t required_stable);

/*
 * Feed cumulative totals.  Returns true when the estimate is usable.
 *
 * The measurement is a lower bound: records still inside the aggregator have
 * not come out yet, so early on it reads as less compression than there really
 * is, and it climbs as the run proceeds.
 *
 * Trusting it after some fixed volume has passed through does not work.  That
 * threshold has to be stated in terms of how much the aggregator can hold, and
 * a job whose whole input is smaller than a few times its aggregator would
 * never reach it -- which is the normal case here, not an edge case.
 *
 * So test the thing that actually matters instead: whether the estimate has
 * stopped climbing.  Once it holds still across several windows, what is held
 * inside has stopped growing relative to what has passed through, and the
 * ratio means what it says.
 */
bool ratio_estimator_observe(ratio_estimator_t *est, uint64_t numerator,
    uint64_t denominator);

bool ratio_estimator_ready(const ratio_estimator_t *est);
double ratio_estimator_get(const ratio_estimator_t *est);

#endif  /* TOP_RATE_ESTIMATOR_H */
