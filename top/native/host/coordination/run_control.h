#ifndef TOP_RUN_CONTROL_H
#define TOP_RUN_CONTROL_H

#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>

typedef struct {
    pthread_mutex_t mutex;
    int initialized;
    int ready_workers;
    int released;
    uint64_t target_ns;
    uint64_t start_ns, end_ns;
    uint64_t start_monotonic_ns, end_monotonic_ns;
} top_run_control_t;

uint64_t top_realtime_ns(void);
int top_control_init(top_run_control_t *control);
int top_control_worker_start(top_run_control_t *control, volatile sig_atomic_t *quit);
void top_control_worker_end(top_run_control_t *control);
int top_control_ready(top_run_control_t *control, int count, volatile sig_atomic_t *quit);
int top_control_release(top_run_control_t *control, const char *dir,
    volatile sig_atomic_t *quit);
FILE *top_control_open(const char *dir, const char *name);
int top_control_publish(FILE *fp, const char *dir, const char *name);
void top_control_pause(void);

#endif
