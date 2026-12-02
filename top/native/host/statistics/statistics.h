#ifndef TOP_HOST_STATISTICS_H
#define TOP_HOST_STATISTICS_H

#include <stdbool.h>
#include <pthread.h>
#include <stddef.h>
#include <time.h>

#include <top_ctx.h>

struct top_validation_summary {
    bool valid;
    const char *status;
    size_t checked_reducers;
    size_t checked_pairs;
    char detail[256];
};

typedef struct top_validation_summary top_validation_summary_t;

struct top_statistics {
    pthread_mutex_t mutex;
    bool initialized;
    int num_mapper;
    int num_reducer;
    size_t local_reducer_target;
    size_t local_reducer_completed;

    bool shuffle_started;
    bool shuffle_finished;
    struct timespec shuffle_start_ts;
    struct timespec shuffle_end_ts;

    struct timespec *mapper_start_ts;
    struct timespec *mapper_end_ts;
    struct timespec *reducer_start_ts;
    struct timespec *reducer_end_ts;
    bool *mapper_started;
    bool *mapper_finished;
    bool *reducer_started;
    bool *reducer_finished;

    size_t *prepared_bytes_by_mapper;
    size_t *host_to_dpu_bytes_by_mapper;
    size_t *host_to_dpu_bytes_by_reducer;
    size_t *dpu_to_host_bytes_by_reducer;
    size_t *result_bytes_by_reducer;

    size_t total_prepared_bytes;
    size_t total_host_to_dpu_bytes;
    size_t total_dpu_to_host_bytes;
    size_t total_result_bytes;
    uint64_t host_reducer_input_pairs;
    uint64_t host_reducer_active_ns;
    uint64_t host_reducer_wait_ns;
    uint64_t host_input_bytes;
    uint64_t host_input_wait_ns;
};

typedef struct top_statistics top_statistics_t;

int top_statistics_init(top_statistics_t *stats, int num_mapper, int num_reducer,
    size_t local_reducer_target);

void top_statistics_destroy(top_statistics_t *stats);

void top_statistics_record_shuffle_start(top_statistics_t *stats);
void top_statistics_record_mapper_prepared(top_statistics_t *stats, int mid,
    size_t bytes);
void top_statistics_record_mapper_start(top_statistics_t *stats, int mid);
void top_statistics_record_mapper_end(top_statistics_t *stats, int mid);
void top_statistics_record_host_to_dpu_block(top_statistics_t *stats, int mid,
    int rid, size_t bytes);
void top_statistics_record_dpu_to_host_block(top_statistics_t *stats, int rid,
    size_t bytes);
void top_statistics_record_reducer_start(top_statistics_t *stats, int rid);
void top_statistics_record_reducer_end(top_statistics_t *stats, int rid,
    size_t result_bytes);
void top_statistics_record_reducer_work(top_statistics_t *stats,
    uint64_t input_pairs, uint64_t active_ns, uint64_t wait_ns);
/* One block offered into the shuffle, and how long the input limiter held it.
 * Without the wait there is no way to tell from a report whether a configured
 * limiter actually bound or was simply never reached. */
void top_statistics_record_input_block(top_statistics_t *stats,
    uint64_t bytes, uint64_t wait_ns);

double top_statistics_shuffle_elapsed_sec(top_statistics_t *stats);

int top_statistics_write_report(top_statistics_t *stats, const top_ctx_t *ctx,
    const char *path, const top_validation_summary_t *validation);

#endif  // TOP_HOST_STATISTICS_H
