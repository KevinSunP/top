#include <coordination/run_control.h>
#include <errno.h>
#include <ctype.h>
#include <limits.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

static uint64_t now_ns(clockid_t id)
{
    struct timespec ts;
    clock_gettime(id, &ts);
    return (uint64_t)ts.tv_sec * UINT64_C(1000000000) + ts.tv_nsec;
}

uint64_t top_realtime_ns(void) { return now_ns(CLOCK_REALTIME); }

void top_control_pause(void)
{
    struct timespec delay = {0, 1000000};
    nanosleep(&delay, NULL);
}

int top_control_init(top_run_control_t *control)
{
    if(pthread_mutex_init(&control->mutex, NULL) != 0) return -1;
    control->initialized = 1;
    return 0;
}

int top_control_worker_start(top_run_control_t *control, volatile sig_atomic_t *quit)
{
    __atomic_add_fetch(&control->ready_workers, 1, __ATOMIC_RELEASE);
    while(!__atomic_load_n(&control->released, __ATOMIC_ACQUIRE)) {
        if(*quit) return -1;
        top_control_pause();
    }
    while(!*quit) {
        uint64_t now = top_realtime_ns();
        if(now >= control->target_ns) break;
        uint64_t remaining = control->target_ns - now;
        if(remaining > 100000) {
            struct timespec delay = {0, (long)(remaining > 1100000 ? 1000000 : remaining - 100000)};
            nanosleep(&delay, NULL);
        }
    }
    if(*quit) return -1;
    pthread_mutex_lock(&control->mutex);
    if(control->start_ns == 0) {
        control->start_ns = top_realtime_ns();
        control->start_monotonic_ns = now_ns(CLOCK_MONOTONIC);
    }
    pthread_mutex_unlock(&control->mutex);
    return 0;
}

void top_control_worker_end(top_run_control_t *control)
{
    pthread_mutex_lock(&control->mutex);
    control->end_ns = top_realtime_ns();
    control->end_monotonic_ns = now_ns(CLOCK_MONOTONIC);
    pthread_mutex_unlock(&control->mutex);
}

int top_control_ready(top_run_control_t *control, int count, volatile sig_atomic_t *quit)
{
    while(__atomic_load_n(&control->ready_workers, __ATOMIC_ACQUIRE) != count) {
        if(*quit) return -1;
        top_control_pause();
    }
    return 0;
}

FILE *top_control_open(const char *dir, const char *name)
{
    char path[PATH_MAX];
    if(snprintf(path, sizeof(path), "%s/%s.tmp", dir, name) >= (int)sizeof(path)) return NULL;
    return fopen(path, "w");
}

int top_control_publish(FILE *fp, const char *dir, const char *name)
{
    char tmp[PATH_MAX], path[PATH_MAX];
    int failed = ferror(fp);
    if(fclose(fp) != 0) failed = 1;
    if(failed) return -1;
    if(snprintf(tmp, sizeof(tmp), "%s/%s.tmp", dir, name) >= (int)sizeof(tmp) ||
       snprintf(path, sizeof(path), "%s/%s", dir, name) >= (int)sizeof(path)) return -1;
    return rename(tmp, path);
}

int top_control_release(top_run_control_t *control, const char *dir, volatile sig_atomic_t *quit)
{
    if(dir != NULL && dir[0] != '\0') {
        char path[PATH_MAX];
        if(snprintf(path, sizeof(path), "%s/start.ns", dir) >= (int)sizeof(path)) return -1;
        while(!*quit) {
            FILE *fp = fopen(path, "r");
            if(fp != NULL) {
                char text[64], *end;
                int valid = fgets(text, sizeof(text), fp) != NULL && fgetc(fp) == EOF;
                fclose(fp);
                if(!valid || !isdigit((unsigned char)text[0])) return -1;
                errno = 0;
                unsigned long long target = strtoull(text, &end, 10);
                if(errno != 0) return -1;
                while(isspace((unsigned char)*end)) ++end;
                if(*end != '\0' || target <= top_realtime_ns() + UINT64_C(100000000)) return -1;
                control->target_ns = target;
                fp = top_control_open(dir, "armed.json");
                if(fp == NULL) return -1;
                fprintf(fp, "{\"target_ns\":%llu}\n", target);
                if(top_control_publish(fp, dir, "armed.json") != 0) return -1;
                break;
            }
            if(errno != ENOENT) return -1;
            top_control_pause();
        }
    }
    if(*quit) return -1;
    __atomic_store_n(&control->released, 1, __ATOMIC_RELEASE);
    return 0;
}
