#define _POSIX_C_SOURCE 200809L
#include "alpha.h"
#include <errno.h>
#include <math.h>
#include <signal.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <sys/stat.h>
#ifdef __linux__
#include <sched.h>
#endif

atomic_bool ta_stopped;
static void stop_signal(int sig) {
    (void)sig;
    atomic_store(&ta_stopped, true);
}
void ta_signals(void) {
    signal(SIGINT, stop_signal);
    signal(SIGTERM, stop_signal);
    signal(SIGPIPE, SIG_IGN);
}
uint64_t ta_now(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * TA_NS + t.tv_nsec;
}
uint64_t ta_realtime(void) {
    struct timespec t;
    clock_gettime(CLOCK_REALTIME, &t);
    return (uint64_t)t.tv_sec * TA_NS + t.tv_nsec;
}
void ta_sleep(uint64_t ns) {
    struct timespec t = {(time_t)(ns / TA_NS), (long)(ns % TA_NS)};
    while (nanosleep(&t, &t) < 0 && errno == EINTR && !atomic_load(&ta_stopped)) {
    }
}
void ta_die(const char *format, ...) {
    va_list ap;
    va_start(ap, format);
    vfprintf(stderr, format, ap);
    va_end(ap);
    fputc('\n', stderr);
    exit(1);
}
void ta_pin(int cpu) {
#ifdef __linux__
    if (cpu >= 0) {
        cpu_set_t s;
        CPU_ZERO(&s);
        CPU_SET(cpu, &s);
        if (pthread_setaffinity_np(pthread_self(), sizeof(s), &s))
            ta_die("Cannot pin thread to CPU %d", cpu);
    }
#else
    (void)cpu;
#endif
}
uint64_t ta_start_monotonic(uint64_t realtime) {
    uint64_t wall = ta_realtime(), mono = ta_now();
    if (realtime < wall)
        ta_die("Start time has already passed");
    return mono + (realtime - wall);
}
FILE *ta_file(const ta_config *cfg, const char *name) {
    char path[2048];
    snprintf(path, sizeof(path), "%s/%s", cfg->out, name);
    if (mkdir(cfg->out, 0755) < 0 && errno != EEXIST)
        ta_die("mkdir %s: %s", cfg->out, strerror(errno));
    FILE *fp = fopen(path, "wx");
    if (!fp)
        ta_die("open %s: %s", path, strerror(errno));
    return fp;
}
FILE *ta_trace_file(const ta_config *cfg, const char *name) {
    if (cfg->top.trace.write_enable)
        return ta_file(cfg, name);
    FILE *fp = fopen("/dev/null", "w");
    if (!fp)
        ta_die("Cannot open null trace");
    return fp;
}
void ta_event(FILE *fp, uint64_t start, const char *event, unsigned phase, uint64_t value) {
    uint64_t now = ta_now();
    fprintf(fp, "%llu,%lld,%s,%u,%llu\n", (unsigned long long)ta_realtime(),
            (long long)(now - start), event, phase, (unsigned long long)value);
    fflush(fp);
}
static void refill(ta_pacer *p, uint64_t now) {
    p->tokens = fminl(p->burst, p->tokens + (long double)(now - p->last_ns) * p->rate / TA_NS);
    p->last_ns = now;
}
void ta_pacer_init(ta_pacer *p, uint64_t rate, uint64_t burst, uint64_t now) {
    *p = (ta_pacer){.tokens = burst, .last_ns = now, .rate = rate, .burst = burst};
}
void ta_pacer_rate(ta_pacer *p, uint64_t rate, uint64_t now) {
    refill(p, now);
    p->rate = rate;
}
uint64_t ta_pacer_wait(ta_pacer *p, uint64_t bytes, uint64_t now) {
    refill(p, now);
    if (p->rate == UINT64_MAX)
        return 0;
    if (!p->rate)
        return TA_NS;
    if (p->tokens >= bytes) {
        p->tokens -= bytes;
        return 0;
    }
    return (uint64_t)ceill((bytes - p->tokens) * TA_NS / p->rate);
}
void ta_observe(ta_observation *o, const ta_counts *d, unsigned phase) {
    pthread_mutex_lock(&o->lock);
#define ADD(f) o->counts.f += d->f
    ADD(input);
    ADD(first_selected);
    ADD(second_selected);
    ADD(eliminated);
    ADD(compute_ns);
    ADD(output);
    ADD(blocks);
    ADD(second_blocks);
    ADD(wait_ns);
    ADD(probe_bytes);
    ADD(input_delay_byte_ns);
    if (d->input_max_delay_ns > o->counts.input_max_delay_ns)
        o->counts.input_max_delay_ns = d->input_max_delay_ns;
    o->counts.resident = d->resident;
    o->counts.phase_input[phase] += d->input;
    o->counts.phase_selected[phase] += d->first_selected + d->second_selected;
#undef ADD
    pthread_mutex_unlock(&o->lock);
}
ta_counts ta_snapshot(ta_observation *o) {
    pthread_mutex_lock(&o->lock);
    ta_counts v = o->counts;
    pthread_mutex_unlock(&o->lock);
    return v;
}
