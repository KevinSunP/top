#define _POSIX_C_SOURCE 200809L

#include <log/log.h>
#include <stdio.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <sys/time.h>

static int log_level = LOG_LEVEL;
static int log_level_mask = LOG_LEVEL_MASK;

static FILE *f = NULL;

#ifndef LOG_USE_TLS
static char log_time_buffer[24];
static pthread_mutex_t log_time_mutex = PTHREAD_MUTEX_INITIALIZER;
#else
static __thread char tls_time_buffer[24];
#endif

int log_open(const char *fname) {
    /* log_close takes no argument; the old call passed one and an empty
     * parameter list let it through. */
    log_close();
    f = fopen(fname, "w");
    if (f == 0) {
        printf("Cannot open log_file %s\n", fname);
        exit(1);
    }
    return 0;
}

inline int set_log_level(int level) {
    log_level = level;
    return log_level;
}

inline int get_log_level() {
    return log_level;
}

int set_log_level_str(const char *str) {
    if (strcmp(str, "INFO") == 0)
        log_level = LOG_LEVEL_INFO;
    else if (strcmp(str, "ERRO") == 0)
        log_level = LOG_LEVEL_ERRO;
    else if (strcmp(str, "WARN") == 0)
        log_level = LOG_LEVEL_WARN;
    else if (strcmp(str, "PERF") == 0)
        log_level = LOG_LEVEL_PERF;
    else if (strcmp(str, "DEBUG") == 0)
        log_level = LOG_LEVEL_DEBUG;
    else
        printf("Unknown log level %s\n", str);
    return log_level;
}

int set_log_level_mask(int mask) {
    log_level_mask = mask;
    return log_level_mask;
}

int lprintf(const char *fmt, ...) {
    va_list ap;

    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    fflush(stdout);

    if (f) {
        va_start(ap, fmt);
        vfprintf(f, fmt, ap);
        va_end(ap);

        fflush(f);
    }
    return 0;
}

#ifndef LOG_USE_TLS
/**
 * Get current time formatted as [HH:MM:SS:nnnnnnnnn] using global buffer
 * Thread-safe version with mutex protection
 * @return: Pointer to global time buffer, or NULL on error
 */
char* log_gettime(void) {
    struct timespec ts;
    struct tm tm_info;

    // Lock mutex for thread safety
    if (pthread_mutex_lock(&log_time_mutex) != 0) {
        return NULL;
    }

    #ifdef LOG_USE_POSIX_199303
    /* Option 1: clock_gettime, with macro defined */
    // Get high precision time
    if (clock_gettime(CLOCK_REALTIME, &ts) != 0) {
        pthread_mutex_unlock(&log_time_mutex);
        return NULL;
    }

    // Thread-safe time conversion
    if (localtime_r(&ts.tv_sec, &tm_info) == NULL) {
        pthread_mutex_unlock(&log_time_mutex);
        return NULL;
    }
    #else
    /* Option 2: gettimeofday, using sys/time.h */
    // Get time with microsecond precision
    if (gettimeofday(&tv, NULL) != 0) {
        pthread_mutex_unlock(&log_time_mutex);
        return NULL;
    }

    // Thread-safe time conversion
    if (localtime_r(&tv.tv_sec, &tm_info) == NULL) {
        pthread_mutex_unlock(&log_time_mutex);
        return NULL;
    }
    #endif  // LOG_USE_POSIX_199303

    // Format timestamp into global buffer
    int result = snprintf(log_time_buffer, sizeof(log_time_buffer),
                         "[%02d:%02d:%02d:%09ld]",
                         tm_info.tm_hour, tm_info.tm_min, tm_info.tm_sec, ts.tv_nsec);

    // Unlock mutex
    pthread_mutex_unlock(&log_time_mutex);

    return (result > 0 && result < sizeof(log_time_buffer)) ? log_time_buffer : NULL;
}
#else
/**
 * Get current time formatted as [HH:MM:SS:nnnnnnnnn] using global buffer
 * Thread-safe version with mutex protection
 * @return: Pointer to global time buffer, or NULL on error
 */
inline char* log_gettime(void) {
    struct timespec ts;
    struct tm tm_info;

    // Fast path - no locks, no allocation
    #ifdef LOG_USE_POSIX_199303
    clock_gettime(CLOCK_REALTIME, &ts);
    localtime_r(&ts.tv_sec, &tm_info);
    #else
    gettimeofday(&tv, NULL);
    localtime_r(&tv.tv_sec, &tm_info);
    #endif  // LOG_USE_POSIX_199303

    snprintf(tls_time_buffer, 24, "[%02d:%02d:%02d:%09ld]",
             tm_info.tm_hour, tm_info.tm_min, tm_info.tm_sec, ts.tv_nsec);

    return tls_time_buffer;
}
#endif  // LOG_USE_TLS

int log_print(int level, const char *fmt, ...) {
    if (level <= log_level && ((log_level_mask >> level) & 1)) {
        va_list ap;

        va_start(ap, fmt);
        vprintf(fmt, ap);
        va_end(ap);
        fflush(stdout);

        if (f) {
            va_start(ap, fmt);
            vfprintf(f, fmt, ap);
            va_end(ap);

            fflush(f);
        }
    }
    return 0;
}

void log_close(void) {
    if (f) {
        fclose(f);
        f = NULL;
    }
}
