#include <alpha_controller/rate_estimator.h>

#include <math.h>
#include <string.h>

void
rate_estimator_init(rate_estimator_t *est, double ewma_weight,
    double busy_threshold, uint32_t min_samples, double ceiling)
{
    if(est == NULL) return;

    memset(est, 0, sizeof(*est));
    est->ewma_weight = (ewma_weight > 0.0 && ewma_weight <= 1.0) ?
        ewma_weight : 0.2;
    est->busy_threshold = (busy_threshold >= 0.0 && busy_threshold <= 1.0) ?
        busy_threshold : 0.1;
    est->min_samples = (min_samples > 0) ? min_samples : 1;
    est->ceiling = (ceiling > 0.0) ? ceiling : 0.0;
}

bool
rate_estimator_observe(rate_estimator_t *est, uint64_t total,
    uint64_t busy_ns, uint64_t wall_ns)
{
    uint64_t d_total;
    uint64_t d_busy;
    uint64_t d_wall;
    double sample;

    if(est == NULL) return false;

    if(!est->primed) {
        est->last_total = total;
        est->last_busy_ns = busy_ns;
        est->last_wall_ns = wall_ns;
        est->primed = true;
        return false;
    }

    /* Counters only ever grow.  If one appears to have gone backwards the
     * caller has handed us a different counter or a wrapped clock, and the
     * honest response is to resynchronise rather than emit a bogus rate. */
    if(total < est->last_total || busy_ns < est->last_busy_ns ||
        wall_ns < est->last_wall_ns) {
        est->last_total = total;
        est->last_busy_ns = busy_ns;
        est->last_wall_ns = wall_ns;
        return false;
    }

    d_total = total - est->last_total;
    d_busy = busy_ns - est->last_busy_ns;
    d_wall = wall_ns - est->last_wall_ns;

    est->last_total = total;
    est->last_busy_ns = busy_ns;
    est->last_wall_ns = wall_ns;

    if(d_wall == 0 || d_busy == 0) {
        ++est->rejected;
        return false;
    }
    /* Capacity samples need work. Arrival-rate samples can include silence. */
    if(d_total == 0 && !est->accept_zero) {
        ++est->rejected;
        return false;
    }
    if((double)d_busy < est->busy_threshold * (double)d_wall) {
        ++est->rejected;
        return false;
    }

    sample = (double)d_total * 1e9 / (double)d_busy;
    if(est->ceiling > 0.0 && sample > est->ceiling) {
        sample = est->ceiling;
    }

    /* Seed on the first qualifying window instead of easing up from zero,
     * which would otherwise take several windows to mean anything. */
    est->estimate = (est->samples == 0) ? sample :
        est->estimate + est->ewma_weight * (sample - est->estimate);
    ++est->samples;
    return true;
}

bool
rate_estimator_ready(const rate_estimator_t *est)
{
    return est != NULL && est->samples >= est->min_samples &&
        est->estimate > 0.0;
}

double
rate_estimator_get(const rate_estimator_t *est)
{
    return rate_estimator_ready(est) ? est->estimate : 0.0;
}

void
ratio_estimator_init(ratio_estimator_t *est, uint64_t min_denominator,
    double tolerance, uint32_t required_stable)
{
    if(est == NULL) return;

    memset(est, 0, sizeof(*est));
    est->min_denominator = (min_denominator > 0) ? min_denominator : 1;
    est->tolerance = (tolerance > 0.0 && tolerance < 1.0) ? tolerance : 0.02;
    est->required_stable = (required_stable > 0) ? required_stable : 10;
    est->previous = -1.0;
}

bool
ratio_estimator_observe(ratio_estimator_t *est, uint64_t numerator,
    uint64_t denominator)
{
    double value;
    double reference;

    if(est == NULL) return false;

    if(denominator < est->min_denominator || denominator == 0) {
        return false;
    }

    value = (double)numerator / (double)denominator;
    /* Output cannot exceed input: an aggregator combines records, it does not
     * invent them.  A value above 1 means the counters disagree, so refuse it
     * rather than feed the controller an impossible shrink ratio. */
    if(value > 1.0) {
        value = 1.0;
    }

    /* The measurement climbs as records held inside the aggregator eventually
     * come out.  Treat it as trustworthy once it stops climbing: that is the
     * observable form of "what is held has stopped growing relative to what
     * has passed through". */
    reference = (est->previous > 0.0) ? est->previous : 1.0;
    if(est->previous >= 0.0 &&
        fabs(value - est->previous) <= est->tolerance * reference) {
        if(est->stable < UINT32_MAX) ++est->stable;
    } else {
        est->stable = 0;
    }

    est->previous = value;
    est->estimate = value;
    est->ready = est->stable >= est->required_stable;
    return est->ready;
}

bool
ratio_estimator_ready(const ratio_estimator_t *est)
{
    return est != NULL && est->ready;
}

double
ratio_estimator_get(const ratio_estimator_t *est)
{
    return ratio_estimator_ready(est) ? est->estimate : 0.0;
}
