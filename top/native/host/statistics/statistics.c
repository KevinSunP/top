#include <statistics/statistics.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

struct duration_summary {
    size_t count;
    double mean_ms;
    double median_ms;
    double min_ms;
    double max_ms;
    double range_ms;
};

static void
top_statistics_now(struct timespec *ts)
{
    if(ts != NULL) {
        (void)clock_gettime(CLOCK_REALTIME, ts);
    }
}

static double
top_statistics_diff_ms(const struct timespec *start, const struct timespec *end)
{
    int64_t sec_diff;
    int64_t nsec_diff;

    if(start == NULL || end == NULL) {
        return 0.0;
    }

    sec_diff = (int64_t)end->tv_sec - (int64_t)start->tv_sec;
    nsec_diff = (int64_t)end->tv_nsec - (int64_t)start->tv_nsec;
    return (double)sec_diff * 1000.0 + (double)nsec_diff / 1000000.0;
}

static int
top_statistics_compare_double(const void *a, const void *b)
{
    double lhs;
    double rhs;

    lhs = *(const double *)a;
    rhs = *(const double *)b;
    if(lhs < rhs) {
        return -1;
    }
    if(lhs > rhs) {
        return 1;
    }
    return 0;
}

static void
top_statistics_format_time(const struct timespec *ts, char *buf, size_t buf_size)
{
    struct tm tm_buf;
    size_t len;

    if(buf == NULL || buf_size == 0) {
        return;
    }
    if(ts == NULL || localtime_r(&(ts->tv_sec), &tm_buf) == NULL) {
        snprintf(buf, buf_size, "n/a");
        return;
    }

    len = strftime(buf, buf_size, "%Y-%m-%d %H:%M:%S", &tm_buf);
    if(len == 0 || len >= buf_size) {
        snprintf(buf, buf_size, "n/a");
        return;
    }
    snprintf(buf + len, buf_size - len, ".%09ld", ts->tv_nsec);
}

static void
top_statistics_compute_summary(const struct timespec *start_ts,
    const struct timespec *end_ts, const bool *finished, int count,
    struct duration_summary *summary)
{
    double *values;
    double total_ms;

    if(summary == NULL) {
        return;
    }

    memset(summary, 0, sizeof(*summary));
    if(count <= 0 || start_ts == NULL || end_ts == NULL || finished == NULL) {
        return;
    }

    values = (double *)calloc((size_t)count, sizeof(*values));
    if(values == NULL) {
        return;
    }

    total_ms = 0.0;
    for(int i = 0; i < count; ++i) {
        if(!finished[i]) {
            continue;
        }
        values[summary->count] = top_statistics_diff_ms(&start_ts[i], &end_ts[i]);
        total_ms += values[summary->count];
        ++summary->count;
    }

    if(summary->count == 0) {
        free(values);
        return;
    }

    qsort(values, summary->count, sizeof(*values), top_statistics_compare_double);
    summary->mean_ms = total_ms / (double)summary->count;
    summary->min_ms = values[0];
    summary->max_ms = values[summary->count - 1];
    summary->range_ms = summary->max_ms - summary->min_ms;
    if((summary->count % 2U) != 0U) {
        summary->median_ms = values[summary->count / 2U];
    } else {
        summary->median_ms = (values[summary->count / 2U - 1U] +
            values[summary->count / 2U]) / 2.0;
    }

    free(values);
}

int
top_statistics_init(top_statistics_t *stats, int num_mapper, int num_reducer,
    size_t local_reducer_target)
{
    if(stats == NULL || num_mapper < 0 || num_reducer < 0) {
        return -1;
    }

    memset(stats, 0, sizeof(*stats));
    if(pthread_mutex_init(&(stats->mutex), NULL) != 0) {
        return -1;
    }
    stats->initialized = true;

    stats->num_mapper = num_mapper;
    stats->num_reducer = num_reducer;
    stats->local_reducer_target = local_reducer_target;

    stats->mapper_start_ts = (struct timespec *)calloc((size_t)num_mapper,
        sizeof(*(stats->mapper_start_ts)));
    stats->mapper_end_ts = (struct timespec *)calloc((size_t)num_mapper,
        sizeof(*(stats->mapper_end_ts)));
    stats->reducer_start_ts = (struct timespec *)calloc((size_t)num_reducer,
        sizeof(*(stats->reducer_start_ts)));
    stats->reducer_end_ts = (struct timespec *)calloc((size_t)num_reducer,
        sizeof(*(stats->reducer_end_ts)));
    stats->mapper_started = (bool *)calloc((size_t)num_mapper,
        sizeof(*(stats->mapper_started)));
    stats->mapper_finished = (bool *)calloc((size_t)num_mapper,
        sizeof(*(stats->mapper_finished)));
    stats->reducer_started = (bool *)calloc((size_t)num_reducer,
        sizeof(*(stats->reducer_started)));
    stats->reducer_finished = (bool *)calloc((size_t)num_reducer,
        sizeof(*(stats->reducer_finished)));
    stats->prepared_bytes_by_mapper = (size_t *)calloc((size_t)num_mapper,
        sizeof(*(stats->prepared_bytes_by_mapper)));
    stats->host_to_dpu_bytes_by_mapper = (size_t *)calloc((size_t)num_mapper,
        sizeof(*(stats->host_to_dpu_bytes_by_mapper)));
    stats->host_to_dpu_bytes_by_reducer = (size_t *)calloc((size_t)num_reducer,
        sizeof(*(stats->host_to_dpu_bytes_by_reducer)));
    stats->dpu_to_host_bytes_by_reducer = (size_t *)calloc((size_t)num_reducer,
        sizeof(*(stats->dpu_to_host_bytes_by_reducer)));
    stats->result_bytes_by_reducer = (size_t *)calloc((size_t)num_reducer,
        sizeof(*(stats->result_bytes_by_reducer)));

    if((num_mapper > 0 && (stats->mapper_start_ts == NULL ||
        stats->mapper_end_ts == NULL || stats->mapper_started == NULL ||
        stats->mapper_finished == NULL || stats->prepared_bytes_by_mapper == NULL ||
        stats->host_to_dpu_bytes_by_mapper == NULL)) ||
        (num_reducer > 0 && (stats->reducer_start_ts == NULL ||
        stats->reducer_end_ts == NULL || stats->reducer_started == NULL ||
        stats->reducer_finished == NULL ||
        stats->host_to_dpu_bytes_by_reducer == NULL ||
        stats->dpu_to_host_bytes_by_reducer == NULL ||
        stats->result_bytes_by_reducer == NULL))) {
        top_statistics_destroy(stats);
        return -1;
    }
    return 0;
}

void
top_statistics_destroy(top_statistics_t *stats)
{
    if(stats == NULL) {
        return;
    }

    free(stats->mapper_start_ts);
    free(stats->mapper_end_ts);
    free(stats->reducer_start_ts);
    free(stats->reducer_end_ts);
    free(stats->mapper_started);
    free(stats->mapper_finished);
    free(stats->reducer_started);
    free(stats->reducer_finished);
    free(stats->prepared_bytes_by_mapper);
    free(stats->host_to_dpu_bytes_by_mapper);
    free(stats->host_to_dpu_bytes_by_reducer);
    free(stats->dpu_to_host_bytes_by_reducer);
    free(stats->result_bytes_by_reducer);
    if(stats->initialized) {
        pthread_mutex_destroy(&(stats->mutex));
    }
    memset(stats, 0, sizeof(*stats));
}

void
top_statistics_record_shuffle_start(top_statistics_t *stats)
{
    if(stats == NULL || !stats->initialized) {
        return;
    }

    pthread_mutex_lock(&(stats->mutex));
    if(!stats->shuffle_started) {
        top_statistics_now(&(stats->shuffle_start_ts));
        stats->shuffle_started = true;
    }
    pthread_mutex_unlock(&(stats->mutex));
}

void
top_statistics_record_mapper_prepared(top_statistics_t *stats, int mid,
    size_t bytes)
{
    if(stats == NULL || !stats->initialized || mid < 0 || mid >= stats->num_mapper) {
        return;
    }

    pthread_mutex_lock(&(stats->mutex));
    stats->prepared_bytes_by_mapper[mid] += bytes;
    stats->total_prepared_bytes += bytes;
    pthread_mutex_unlock(&(stats->mutex));
}

void
top_statistics_record_mapper_start(top_statistics_t *stats, int mid)
{
    if(stats == NULL || !stats->initialized || mid < 0 || mid >= stats->num_mapper) {
        return;
    }

    pthread_mutex_lock(&(stats->mutex));
    if(!stats->mapper_started[mid]) {
        top_statistics_now(&(stats->mapper_start_ts[mid]));
        stats->mapper_started[mid] = true;
    }
    pthread_mutex_unlock(&(stats->mutex));
}

void
top_statistics_record_mapper_end(top_statistics_t *stats, int mid)
{
    if(stats == NULL || !stats->initialized || mid < 0 || mid >= stats->num_mapper) {
        return;
    }

    pthread_mutex_lock(&(stats->mutex));
    if(stats->mapper_started[mid] && !stats->mapper_finished[mid]) {
        top_statistics_now(&(stats->mapper_end_ts[mid]));
        stats->mapper_finished[mid] = true;
    }
    pthread_mutex_unlock(&(stats->mutex));
}

void
top_statistics_record_host_to_dpu_block(top_statistics_t *stats, int mid,
    int rid, size_t bytes)
{
    if(stats == NULL || !stats->initialized || bytes == 0) {
        return;
    }

    pthread_mutex_lock(&(stats->mutex));
    if(mid >= 0 && mid < stats->num_mapper) {
        stats->host_to_dpu_bytes_by_mapper[mid] += bytes;
    }
    if(rid >= 0 && rid < stats->num_reducer) {
        stats->host_to_dpu_bytes_by_reducer[rid] += bytes;
    }
    stats->total_host_to_dpu_bytes += bytes;
    pthread_mutex_unlock(&(stats->mutex));
}

void
top_statistics_record_dpu_to_host_block(top_statistics_t *stats, int rid,
    size_t bytes)
{
    if(stats == NULL || !stats->initialized || rid < 0 || rid >= stats->num_reducer) {
        return;
    }

    pthread_mutex_lock(&(stats->mutex));
    stats->dpu_to_host_bytes_by_reducer[rid] += bytes;
    stats->total_dpu_to_host_bytes += bytes;
    pthread_mutex_unlock(&(stats->mutex));
}

void
top_statistics_record_reducer_start(top_statistics_t *stats, int rid)
{
    if(stats == NULL || !stats->initialized || rid < 0 || rid >= stats->num_reducer) {
        return;
    }

    pthread_mutex_lock(&(stats->mutex));
    if(!stats->reducer_started[rid]) {
        top_statistics_now(&(stats->reducer_start_ts[rid]));
        stats->reducer_started[rid] = true;
    }
    pthread_mutex_unlock(&(stats->mutex));
}

void
top_statistics_record_reducer_end(top_statistics_t *stats, int rid,
    size_t result_bytes)
{
    if(stats == NULL || !stats->initialized || rid < 0 || rid >= stats->num_reducer) {
        return;
    }

    pthread_mutex_lock(&(stats->mutex));
    if(!stats->reducer_started[rid]) {
        top_statistics_now(&(stats->reducer_start_ts[rid]));
        stats->reducer_started[rid] = true;
    }
    if(!stats->reducer_finished[rid]) {
        top_statistics_now(&(stats->reducer_end_ts[rid]));
        stats->reducer_finished[rid] = true;
        stats->result_bytes_by_reducer[rid] = result_bytes;
        stats->total_result_bytes += result_bytes;
        ++stats->local_reducer_completed;
        if(!stats->shuffle_finished &&
            stats->local_reducer_completed >= stats->local_reducer_target) {
            top_statistics_now(&(stats->shuffle_end_ts));
            stats->shuffle_finished = true;
        }
    }
    pthread_mutex_unlock(&(stats->mutex));
}

void
top_statistics_record_reducer_work(top_statistics_t *stats,
    uint64_t input_pairs, uint64_t active_ns, uint64_t wait_ns)
{
    if(stats == NULL || !stats->initialized) {
        return;
    }
    pthread_mutex_lock(&(stats->mutex));
    stats->host_reducer_input_pairs += input_pairs;
    stats->host_reducer_active_ns += active_ns;
    stats->host_reducer_wait_ns += wait_ns;
    pthread_mutex_unlock(&(stats->mutex));
}

void
top_statistics_record_input_block(top_statistics_t *stats, uint64_t bytes,
    uint64_t wait_ns)
{
    if(stats == NULL || !stats->initialized) {
        return;
    }
    pthread_mutex_lock(&(stats->mutex));
    stats->host_input_bytes += bytes;
    stats->host_input_wait_ns += wait_ns;
    pthread_mutex_unlock(&(stats->mutex));
}

double
top_statistics_shuffle_elapsed_sec(top_statistics_t *stats)
{
    double elapsed_ms;

    if(stats == NULL || !stats->initialized) {
        return 0.0;
    }

    pthread_mutex_lock(&(stats->mutex));
    if(!stats->shuffle_started || !stats->shuffle_finished) {
        elapsed_ms = 0.0;
    } else {
        elapsed_ms = top_statistics_diff_ms(&(stats->shuffle_start_ts),
            &(stats->shuffle_end_ts));
    }
    pthread_mutex_unlock(&(stats->mutex));
    return elapsed_ms / 1000.0;
}

int
top_statistics_write_report(top_statistics_t *stats, const top_ctx_t *ctx,
    const char *path, const top_validation_summary_t *validation)
{
    FILE *fp;
    struct duration_summary mapper_summary;
    struct duration_summary reducer_summary;
    char start_buf[64];
    char end_buf[64];
    double shuffle_elapsed_ms;

    if(stats == NULL || ctx == NULL || path == NULL) {
        return -1;
    }

    fp = fopen(path, "w");
    if(fp == NULL) {
        return -1;
    }

    pthread_mutex_lock(&(stats->mutex));
    top_statistics_compute_summary(stats->mapper_start_ts, stats->mapper_end_ts,
        stats->mapper_finished, stats->num_mapper, &mapper_summary);
    top_statistics_compute_summary(stats->reducer_start_ts, stats->reducer_end_ts,
        stats->reducer_finished, stats->num_reducer, &reducer_summary);

    top_statistics_format_time(stats->shuffle_started ?
        &(stats->shuffle_start_ts) : NULL, start_buf, sizeof(start_buf));
    top_statistics_format_time(stats->shuffle_finished ?
        &(stats->shuffle_end_ts) : NULL, end_buf, sizeof(end_buf));
    shuffle_elapsed_ms = (stats->shuffle_started && stats->shuffle_finished) ?
        top_statistics_diff_ms(&(stats->shuffle_start_ts), &(stats->shuffle_end_ts)) : 0.0;

    fprintf(fp, "[shuffle]\n");
    fprintf(fp, "start_time = %s\n", start_buf);
    fprintf(fp, "end_time = %s\n", end_buf);
    fprintf(fp, "elapsed_ms = %.3f\n", shuffle_elapsed_ms);
    fprintf(fp, "\n[mapper_time_summary]\n");
    fprintf(fp, "count = %zu\n", mapper_summary.count);
    fprintf(fp, "mean_ms = %.3f\n", mapper_summary.mean_ms);
    fprintf(fp, "median_ms = %.3f\n", mapper_summary.median_ms);
    fprintf(fp, "min_ms = %.3f\n", mapper_summary.min_ms);
    fprintf(fp, "max_ms = %.3f\n", mapper_summary.max_ms);
    fprintf(fp, "range_ms = %.3f\n", mapper_summary.range_ms);
    fprintf(fp, "\n[reducer_time_summary]\n");
    fprintf(fp, "count = %zu\n", reducer_summary.count);
    fprintf(fp, "mean_ms = %.3f\n", reducer_summary.mean_ms);
    fprintf(fp, "median_ms = %.3f\n", reducer_summary.median_ms);
    fprintf(fp, "min_ms = %.3f\n", reducer_summary.min_ms);
    fprintf(fp, "max_ms = %.3f\n", reducer_summary.max_ms);
    fprintf(fp, "range_ms = %.3f\n", reducer_summary.range_ms);

    fprintf(fp, "\n[byte_totals]\n");
    fprintf(fp, "prepared_kv_bytes = %zu\n", stats->total_prepared_bytes);
    fprintf(fp, "host_to_dpu_bytes_including_metadata = %zu\n",
        stats->total_host_to_dpu_bytes);
    fprintf(fp, "dpu_to_host_bytes_including_metadata = %zu\n",
        stats->total_dpu_to_host_bytes);
    fprintf(fp, "result_kv_bytes = %zu\n", stats->total_result_bytes);

    fprintf(fp, "\n[host_input_service]\n");
    fprintf(fp, "configured_rate_limit_bytes_per_sec = %llu\n",
        (unsigned long long)ctx->config.host_input.rate_limit_bytes_per_sec);
    fprintf(fp, "offered_bytes = %llu\n",
        (unsigned long long)stats->host_input_bytes);
    fprintf(fp, "rate_limit_wait_ns = %llu\n",
        (unsigned long long)stats->host_input_wait_ns);

    fprintf(fp, "\n[host_reducer_service]\n");
    fprintf(fp, "configured_rate_limit_pairs_per_sec = %llu\n",
        (unsigned long long)ctx->config.host_reducer.rate_limit_pairs_per_sec);
    fprintf(fp, "input_pairs = %llu\n",
        (unsigned long long)stats->host_reducer_input_pairs);
    fprintf(fp, "active_compute_ns = %llu\n",
        (unsigned long long)stats->host_reducer_active_ns);
    fprintf(fp, "rate_limit_wait_ns = %llu\n",
        (unsigned long long)stats->host_reducer_wait_ns);
    fprintf(fp, "active_throughput_pairs_per_sec = %.3f\n",
        stats->host_reducer_active_ns == 0 ? 0.0 :
        (double)stats->host_reducer_input_pairs * 1e9 /
        (double)stats->host_reducer_active_ns);

    fprintf(fp, "\n[mappers]\n");
    for(int mid = 0; mid < stats->num_mapper; ++mid) {
        double start_ms;
        double end_ms;
        double elapsed_ms;

        if(stats->mapper_started[mid] && stats->shuffle_started) {
            start_ms = top_statistics_diff_ms(&(stats->shuffle_start_ts),
                &(stats->mapper_start_ts[mid]));
        } else {
            start_ms = -1.0;
        }
        if(stats->mapper_finished[mid] && stats->shuffle_started) {
            end_ms = top_statistics_diff_ms(&(stats->shuffle_start_ts),
                &(stats->mapper_end_ts[mid]));
            elapsed_ms = top_statistics_diff_ms(&(stats->mapper_start_ts[mid]),
                &(stats->mapper_end_ts[mid]));
        } else {
            end_ms = -1.0;
            elapsed_ms = -1.0;
        }

        fprintf(fp,
            "mid=%d prepared_kv_bytes=%zu host_to_dpu_bytes_including_metadata=%zu start_ms=%.3f end_ms=%.3f elapsed_ms=%.3f\n",
            mid, stats->prepared_bytes_by_mapper[mid],
            stats->host_to_dpu_bytes_by_mapper[mid], start_ms, end_ms,
            elapsed_ms);
    }

    fprintf(fp, "\n[reducers]\n");
    for(int rid = 0; rid < stats->num_reducer; ++rid) {
        double start_ms;
        double end_ms;
        double elapsed_ms;

        if(stats->reducer_started[rid] && stats->shuffle_started) {
            start_ms = top_statistics_diff_ms(&(stats->shuffle_start_ts),
                &(stats->reducer_start_ts[rid]));
        } else {
            start_ms = -1.0;
        }
        if(stats->reducer_finished[rid] && stats->shuffle_started) {
            end_ms = top_statistics_diff_ms(&(stats->shuffle_start_ts),
                &(stats->reducer_end_ts[rid]));
            elapsed_ms = top_statistics_diff_ms(&(stats->reducer_start_ts[rid]),
                &(stats->reducer_end_ts[rid]));
        } else {
            end_ms = -1.0;
            elapsed_ms = -1.0;
        }

        fprintf(fp,
            "rid=%d host_to_dpu_bytes_including_metadata=%zu dpu_to_host_bytes_including_metadata=%zu result_kv_bytes=%zu start_ms=%.3f end_ms=%.3f elapsed_ms=%.3f\n",
            rid, stats->host_to_dpu_bytes_by_reducer[rid],
            stats->dpu_to_host_bytes_by_reducer[rid],
            stats->result_bytes_by_reducer[rid], start_ms, end_ms, elapsed_ms);
    }

    fprintf(fp, "\n[validation]\n");
    if(validation != NULL) {
        fprintf(fp, "status = %s\n", validation->status != NULL ? validation->status : (validation->valid ? "pass" : "fail"));
        fprintf(fp, "checked_reducers = %zu\n", validation->checked_reducers);
        fprintf(fp, "checked_pairs = %zu\n", validation->checked_pairs);
        fprintf(fp, "detail = %s\n",
            validation->detail[0] != '\0' ? validation->detail : "n/a");
    } else {
        fprintf(fp, "status = not_run\n");
    }

    pthread_mutex_unlock(&(stats->mutex));
    fclose(fp);
    return 0;
}
