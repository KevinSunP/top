#include <jni.h>
#include <sys/resource.h>
#include <runtime.c>
#include <partitioner/spark_partition.h>

typedef struct spark_mapper {
    runtime_t *rt;
    int mid;
    partitioner_t *partitioner;
    block_counter_send_t *partition_counters, *send_counters;
    mapper_compute_state_t compute;
    bool use_compute, finished;
} spark_mapper_t;

typedef struct spark_session {
    runtime_t rt;
    pthread_t threads[TOP_MAX_WORKER];
    int thread_count, queue_count;
    spark_mapper_t *mappers[32];
    bool jvm_completed[32];
} spark_session_t;

static spark_session_t *session;
static pthread_rwlock_t lifecycle = PTHREAD_RWLOCK_INITIALIZER;

static void release_lease(int *guard)
{ (void)guard; pthread_rwlock_unlock(&lifecycle); }

/* Closing aborts waiters, then waits for active JNI calls to leave the runtime. */
#define READ_LEASE() \
    pthread_rwlock_rdlock(&lifecycle); \
    int lease __attribute__((cleanup(release_lease))) = 0
#define WRITE_LEASE() \
    pthread_rwlock_wrlock(&lifecycle); \
    int lease __attribute__((cleanup(release_lease))) = 0

static void fail(JNIEnv *env, const char *message)
{
    if(!(*env)->ExceptionCheck(env))
        (*env)->ThrowNew(env, (*env)->FindClass(env, "java/lang/IllegalStateException"), message);
}

static void abort_session(spark_session_t *s)
{
    if(!s) return;
    s->rt.ctx.force_quit = 1;
    for(int i = 0; i < s->queue_count; ++i) block_queue_close(&s->rt.worker_queues[i]);
}

static void *reduce_worker(void *arg)
{
    worker_runtime_t *w = arg;
    runtime_t *rt = w->rt;
    size_t remaining = w->plan->num_reducer_ids;
    while(remaining && !rt->ctx.force_quit) {
        struct block_metadata_t *b = block_queue_pop(&rt->worker_queues[w->plan->worker_id], &rt->ctx.force_quit);
        if(!b) continue;
        int done = process_dpu_reducer_block(rt, b);
        free(b);
        if(done < 0) { abort_session(session); break; }
        if(done) --remaining;
    }
    return NULL;
}

JNIEXPORT void JNICALL Java_org_apache_spark_shuffle_top_TopNative_checkFilter
(JNIEnv *env, jclass cls, jlong runtime, jint field, jint minimum, jint maximum)
{
    (void)cls;
    READ_LEASE();
    spark_session_t *s = session;
    if(!s || runtime != (jlong)(intptr_t)s || s->rt.ctx.config.mode != TOP_MODE_FILTER ||
       (int)s->rt.ctx.config.filter.field != field || s->rt.ctx.config.filter.min != minimum ||
       s->rt.ctx.config.filter.max != maximum) {
        abort_session(s);
        fail(env, "Spark/native filter descriptors disagree");
    }
}

JNIEXPORT void JNICALL Java_org_apache_spark_shuffle_top_TopNative_checkQuery
(JNIEnv *env, jclass cls, jlong runtime, jint mode, jlong k, jstring digest)
{
    (void)cls; READ_LEASE(); spark_session_t *s = session;
    const char *hex = (*env)->GetStringUTFChars(env, digest, NULL);
    if(!hex) return;
    int valid = s && runtime == (jlong)(intptr_t)s && top_query_mode(mode) &&
        (int)s->rt.ctx.config.mode == mode && k >= 0 && s->rt.ctx.config.query.k == (uint64_t)k;
    if(valid && mode == TOP_MODE_SEMIJOIN)
        valid = s->rt.ctx.config.query.build_digest && !strcmp(hex, s->rt.ctx.config.query.build_digest);
    (*env)->ReleaseStringUTFChars(env, digest, hex);
    if(!valid) { abort_session(s); fail(env, "Spark/native query descriptors disagree"); }
}

JNIEXPORT jlong JNICALL Java_org_apache_spark_shuffle_top_TopNative_open
(JNIEnv *env, jclass cls, jstring config, jlong write_size, jlong read_size, jlong spill_size,
 jboolean variable_input, jboolean jvm_final, jlong buffer_size, jstring buffer_directory)
{
    (void)cls;
    WRITE_LEASE();
    if(session) { fail(env, "TOP supports one native runtime per executor"); return 0; }
    session = calloc(1, sizeof(*session));
    if(!session) { fail(env, "Unable to allocate TOP session"); return 0; }
    runtime_t *rt = &session->rt;
    rt->jvm_final = jvm_final;
    const char *path = (*env)->GetStringUTFChars(env, config, NULL);
    if(!path) return 0;
    int rc = top_config_load_file(path, &rt->ctx.config);
    (*env)->ReleaseStringUTFChars(env, config, path);
    if(rc < 0 || top_config_validate(&rt->ctx.config) < 0 ||
       load_topology(&rt->ctx) < 0 || normalize_config(&rt->ctx) < 0 ||
       validate_host_config(&rt->ctx, variable_input) < 0 || rt->ctx.config.transport != TOP_TRANSPORT_DPU ||
       rt->ctx.num_mapper != 32 || rt->ctx.num_reducer != 32 ||
       ((rt->ctx.config.mode == TOP_MODE_REDUCE || rt->ctx.config.mode == TOP_MODE_DISTINCT) &&
        !rt->jvm_final && rt->ctx.config.host_reducer_aggr_config.type != AGGR_HASHMAP_UNLIMITED)) goto error;
    if(rt->jvm_final && rt->ctx.config.mode != TOP_MODE_REDUCE &&
       rt->ctx.config.mode != TOP_MODE_DISTINCT && rt->ctx.config.mode != TOP_MODE_SORT &&
       rt->ctx.config.mode != TOP_MODE_FILTER && !top_query_mode(rt->ctx.config.mode)) goto error;
    if(rt->ctx.config.mode == TOP_MODE_SEMIJOIN && top_membership_load(&rt->ctx.build,
        rt->ctx.config.query.build_path, rt->ctx.config.query.build_digest,
        rt->ctx.config.query.build_budget_bytes, 0, 0)) goto error;
    jlong sizes[] = {write_size, read_size, spill_size};
    for(int i = 0; i < 3; ++i)
        if(sizes[i] <= 0 || (uint64_t)sizes[i] > SIZE_MAX ||
           (uint64_t)sizes[i] < rt->ctx.config.block_size ||
           (uint64_t)sizes[i] % rt->ctx.config.block_size) goto error;
    rt->write_size = write_size; rt->read_size = read_size; rt->spill_size = spill_size;
    rt->ctx.max_kv_per_block = (rt->ctx.config.block_size - sizeof(struct block_metadata_t)) / sizeof(kv_pair_t);
    if(build_local_id_maps(&rt->ctx) < 0 || plan_workers(&rt->ctx) < 0 ||
       top_statistics_init(&rt->stats, 32, 32, rt->ctx.num_local_reducer) < 0 ||
       host_reducer_pacer_init(rt) < 0 || host_input_pacer_init(rt) < 0 ||
       init_reducer_runtime(rt) < 0) goto error;
    if(rt->jvm_final) {
        if(buffer_size < 0 || (uint64_t)buffer_size > SIZE_MAX) goto error;
        rt->spool_budget.limit = (size_t)buffer_size;
        atomic_init(&rt->spool_budget.used, 0);
        atomic_init(&rt->spool_budget.peak, 0);
        rt->spools = calloc(rt->ctx.num_local_reducer, sizeof(*rt->spools));
        if(!rt->spools) goto error;
        const char *directory = (*env)->GetStringUTFChars(env, buffer_directory, NULL);
        if(!directory) goto error;
        for(size_t i = 0; i < rt->ctx.num_local_reducer; ++i) {
            if(record_spool_init(&rt->spools[i], &rt->spool_budget, directory) < 0) break;
            ++rt->spool_count;
        }
        (*env)->ReleaseStringUTFChars(env, buffer_directory, directory);
        if(rt->spool_count != rt->ctx.num_local_reducer) goto error;
    }
    rt->worker_queues = calloc(rt->ctx.worker_count, sizeof(*rt->worker_queues));
    rt->workers = calloc(rt->ctx.worker_count, sizeof(*rt->workers));
    if(!rt->worker_queues || !rt->workers) goto error;
    for(int i = 0; i < rt->ctx.worker_count; ++i) {
        if(block_queue_init(&rt->worker_queues[i]) < 0) goto error;
        ++session->queue_count;
        rt->workers[i].rt = rt;
        rt->workers[i].plan = &rt->ctx.workers[i];
        if(pthread_create(&session->threads[i], NULL, reduce_worker, &rt->workers[i])) goto error;
        ++session->thread_count;
    }
#if TOP_HOST_WITH_DOCA
    (void)doca_log_backend_create_standard();
#endif
    if(dpu_transport_init(rt) < 0) goto error;
    return (jlong)(uintptr_t)session;
error:
    abort_session(session);
    fail(env, "TOP initialization failed; consult executor DOCA log and configuration");
    return 0;
}

static int emit(spark_mapper_t *m, struct block_metadata_t *b, bool fin)
{
    if(m->use_compute) return mapper_compute_consume_block(&m->compute, b);
    if(fin) b->flag |= BLOCK_META_FLAG_FIN;
    assign_send_bid(b, &m->send_counters[b->rid], fin);
    return transport_send_block(m->rt, b);
}

JNIEXPORT jlong JNICALL Java_org_apache_spark_shuffle_top_TopNative_mapperOpen
(JNIEnv *env, jclass cls, jlong handle, jint mid, jintArray bounds)
{
    (void)cls;
    READ_LEASE();
    if(!session) { fail(env, "TOP runtime is closed"); return 0; }
    spark_session_t *s = (void *)(uintptr_t)handle;
    if(!s || mid < 0 || mid >= 32 || s->rt.ctx.mapper_local_index[mid] < 0 || s->rt.ctx.force_quit) {
        fail(env, "Invalid TOP mapper owner or aborted runtime"); return 0;
    }
    spark_mapper_t *m = calloc(1, sizeof(*m));
    if(!m) { fail(env, "Unable to allocate mapper"); return 0; }
    spark_mapper_t *empty = NULL;
    if(!__atomic_compare_exchange_n(&s->mappers[mid], &empty, m, false, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) {
        free(m); fail(env, "Mapper retries are disabled"); return 0;
    }
    m->rt = &s->rt; m->mid = mid;
    m->partition_counters = calloc(32, sizeof(*m->partition_counters));
    m->send_counters = calloc(32, sizeof(*m->send_counters));
    if(!m->partition_counters || !m->send_counters) goto error;
    for(int r = 0; r < 32; ++r) {
        block_counter_send_init(&m->partition_counters[r]);
        block_counter_send_init(&m->send_counters[r]);
    }
    m->partitioner = partitioner_create(s->rt.ctx.sid, mid, 32, s->rt.ctx.config.block_size,
        s->rt.ctx.config.partitioner, m->partition_counters);
    if(!m->partitioner) goto error;
    int n = bounds ? (*env)->GetArrayLength(env, bounds) : 0;
    if(n > 31 || (s->rt.ctx.config.mode == TOP_MODE_SORT && !bounds)) goto error;
    int values[31];
    if(n) (*env)->GetIntArrayRegion(env, bounds, 0, n, values);
    for(int i = 1; i < n; ++i) if(values[i] <= values[i-1]) goto error;
    if(partitioner_set_spark(m->partitioner, s->rt.ctx.config.mode == TOP_MODE_DISTINCT, values, n) < 0) goto error;
    m->use_compute = mapper_host_compute_enabled(&s->rt);
    if(m->use_compute && mapper_compute_init(&s->rt, mid, m->send_counters, &m->compute) < 0) goto error;
    top_statistics_record_shuffle_start(&s->rt.stats);
    top_statistics_record_mapper_start(&s->rt.stats, mid);
    return (jlong)(uintptr_t)m;
error:
    abort_session(s); fail(env, "Unable to initialize TOP mapper"); return 0;
}

JNIEXPORT void JNICALL Java_org_apache_spark_shuffle_top_TopNative_append
(JNIEnv *env, jclass cls, jlong handle, jobject buffer, jint count)
{
    (void)cls;
    READ_LEASE();
    if(!session) { fail(env, "TOP runtime is closed"); return; }
    spark_mapper_t *m = (void *)(uintptr_t)handle;
    kv_pair_t *pairs = (*env)->GetDirectBufferAddress(env, buffer);
    jlong capacity = (*env)->GetDirectBufferCapacity(env, buffer);
    if(!m || !pairs || count < 0 || capacity < (jlong)count * 8 || m->finished) {
        fail(env, "Invalid TOP mapper batch"); return;
    }
    top_statistics_record_mapper_prepared(&m->rt->stats, m->mid, (size_t)count * 8);
    for(int i = 0; i < count; ++i) {
        if(m->rt->ctx.force_quit) { fail(env, "TOP runtime aborted"); return; }
        struct block_metadata_t *b = partitioner_insert(m->partitioner, &pairs[i]);
        if(partitioner_failed(m->partitioner) || (b && emit(m, b, false) < 0)) {
            abort_session(session); fail(env, "TOP mapper transfer failed"); return;
        }
    }
}

JNIEXPORT void JNICALL Java_org_apache_spark_shuffle_top_TopNative_finish
(JNIEnv *env, jclass cls, jlong handle)
{
    (void)cls;
    READ_LEASE();
    if(!session) { fail(env, "TOP runtime is closed"); return; }
    spark_mapper_t *m = (void *)(uintptr_t)handle;
    if(!m || m->finished || m->rt->ctx.force_quit) { fail(env, "Invalid mapper finish"); return; }
    bool flushed[32] = {false};
    struct block_metadata_t *b;
    while((b = partitioner_take_pending(m->partitioner))) {
        flushed[b->rid] = true;
        if(emit(m, b, true) < 0) goto error;
    }
    if(m->use_compute) {
        if(mapper_compute_finalize(&m->compute) < 0) goto error;
    } else for(int r = 0; r < 32; ++r) if(!flushed[r]) {
        b = make_empty_fin_block(m->rt, m->mid, r, m->send_counters);
        if(!b || transport_send_block(m->rt, b) < 0) goto error;
    }
    m->finished = true;
    partitioner_destroy(&m->partitioner);
    mapper_compute_destroy(&m->compute);
    top_statistics_record_mapper_end(&m->rt->stats, m->mid);
    return;
error:
    abort_session(session); fail(env, "TOP mapper FIN failed");
}

JNIEXPORT jint JNICALL Java_org_apache_spark_shuffle_top_TopNative_read
(JNIEnv *env, jclass cls, jlong handle, jint rid, jlong offset, jobject buffer)
{
    (void)cls;
    READ_LEASE();
    if(!session) { fail(env, "TOP runtime is closed"); return 0; }
    spark_session_t *s = (void *)(uintptr_t)handle;
    void *out = (*env)->GetDirectBufferAddress(env, buffer);
    jlong bytes = (*env)->GetDirectBufferCapacity(env, buffer);
    if(!s || !out || bytes < 8 || rid < 0 || rid >= 32 || offset < 0 || s->rt.ctx.force_quit) {
        fail(env, "Invalid reducer read or aborted TOP runtime"); return -1;
    }
    int local = s->rt.ctx.reducer_local_index[rid];
    if(local < 0) { fail(env, "Reducer scheduled on the wrong host"); return -1; }
    if(s->rt.jvm_final) {
        int capacity = (int)((bytes / 8 > INT_MAX) ? INT_MAX : bytes / 8);
        int count = record_spool_read(&s->rt.spools[local], (uint64_t)offset, out, capacity);
        if(count == -1) { abort_session(s); fail(env, "Unable to read TOP partial records"); }
        return count;
    }
    if(!__atomic_load_n(&s->rt.ctx.reducer_completed[local], __ATOMIC_ACQUIRE)) return -2;
    top_reducer_result_t *r = &s->rt.ctx.results[local];
    if((uint64_t)offset > r->count) { fail(env, "Reducer offset exceeds result length"); return -1; }
    size_t count = r->count - offset;
    if(count > (size_t)bytes / 8) count = (size_t)bytes / 8;
    if(count && top_result_read(r, (size_t)offset, out, (size_t)count)) { fail(env, "Native result read failed"); return 0; }
    return (jint)count;
}

JNIEXPORT void JNICALL Java_org_apache_spark_shuffle_top_TopNative_finishRead
(JNIEnv *env, jclass cls, jlong handle, jint rid, jlong records)
{
    (void)cls;
    READ_LEASE();
    spark_session_t *s = (void *)(uintptr_t)handle;
    if(!session || s != session || !s->rt.jvm_final || s->rt.ctx.force_quit ||
       rid < 0 || rid >= 32 || records < 0 || (uint64_t)records > SIZE_MAX / 8) {
        fail(env, "Invalid JVM reducer completion"); return;
    }
    int local = s->rt.ctx.reducer_local_index[rid];
    if(local < 0) { fail(env, "Reducer scheduled on the wrong host"); return; }
    record_spool_t *spool = &s->rt.spools[local];
    pthread_mutex_lock(&spool->mutex);
    bool drained = spool->finished && spool->consumed == spool->written;
    pthread_mutex_unlock(&spool->mutex);
    bool expected = false;
    if(!drained || !__atomic_compare_exchange_n(&s->jvm_completed[local], &expected, true,
                                               false, __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE)) {
        fail(env, "JVM reducer did not consume exactly one complete stream"); return;
    }
    top_statistics_record_reducer_end(&s->rt.stats, rid, (size_t)records * 8);
}

JNIEXPORT jstring JNICALL Java_org_apache_spark_shuffle_top_TopNative_statistics
(JNIEnv *env, jclass cls, jlong handle)
{
    (void)cls;
    READ_LEASE();
    if(!session) { fail(env, "TOP runtime is closed"); return NULL; }
    spark_session_t *s = (void *)(uintptr_t)handle;
    if(!s) { fail(env, "Missing TOP session"); return NULL; }
    runtime_t *rt = &s->rt;
    struct rusage usage; getrusage(RUSAGE_SELF, &usage);
    uint64_t partial_records = 0, consumed_records = 0, staging_spill = 0;
    for(size_t i = 0; i < rt->spool_count; ++i) {
        pthread_mutex_lock(&rt->spools[i].mutex);
        partial_records += rt->spools[i].written;
        consumed_records += rt->spools[i].consumed;
        staging_spill += rt->spools[i].spill_bytes;
        pthread_mutex_unlock(&rt->spools[i].mutex);
    }
    char report[2048];
    double elapsed = top_statistics_shuffle_elapsed_sec(&rt->stats);
    char report_path[4096];
    snprintf(report_path, sizeof(report_path), "%s/native-statistics.txt", rt->ctx.config.output.dir);
    if(top_statistics_write_report(&rt->stats, &rt->ctx, report_path, NULL) < 0) {
        fail(env, "Unable to write native statistics"); return NULL;
    }
    pthread_mutex_lock(&rt->stats.mutex);
    snprintf(report, sizeof(report),
        "{\"eid\":%d,\"pid\":%ld,\"host_to_dpu_bytes\":%zu,\"dpu_to_host_bytes\":%zu,"
        "\"native_shuffle_seconds\":%.9f,\"reducer_active_ns\":%llu,\"result_bytes\":%zu,\"prepared_bytes\":%zu,\"completed_reducers\":%zu,"
        "\"write_size\":%zu,\"read_size\":%zu,\"spill_size\":%zu,\"peak_rss_kib\":%ld,"
        "\"final_aggregator\":\"%s\",\"partial_records\":%llu,\"consumed_records\":%llu,"
        "\"staging_peak_bytes\":%zu,\"staging_spill_bytes\":%llu}",
        rt->ctx.eid, (long)getpid(), rt->stats.total_host_to_dpu_bytes, rt->stats.total_dpu_to_host_bytes,
        elapsed, (unsigned long long)rt->stats.host_reducer_active_ns, rt->stats.total_result_bytes, rt->stats.total_prepared_bytes, rt->stats.local_reducer_completed,
        rt->write_size, rt->read_size, rt->ctx.config.enable_spill_back ? rt->spill_size : 0, usage.ru_maxrss,
        rt->jvm_final ? "spark" : "native", (unsigned long long)partial_records,
        (unsigned long long)consumed_records, rt->jvm_final ? atomic_load(&rt->spool_budget.peak) : 0,
        (unsigned long long)staging_spill);
    pthread_mutex_unlock(&rt->stats.mutex);
    return (*env)->NewStringUTF(env, report);
}

JNIEXPORT void JNICALL Java_org_apache_spark_shuffle_top_TopNative_complete
(JNIEnv *env, jclass cls, jlong handle)
{
    (void)cls;
    READ_LEASE();
    if(!session) { fail(env, "TOP runtime is closed"); return; }
    spark_session_t *s = (void *)(uintptr_t)handle;
    if(!s || s->rt.ctx.force_quit) { fail(env, "TOP runtime aborted"); return; }
    for(size_t i = 0; i < s->rt.ctx.num_local_reducer; ++i)
        if(!__atomic_load_n(&s->rt.ctx.reducer_completed[i], __ATOMIC_ACQUIRE) ||
           (s->rt.jvm_final && !__atomic_load_n(&s->jvm_completed[i], __ATOMIC_ACQUIRE))) {
            fail(env, "TOP reducers have not completed"); return;
        }
    __atomic_store_n(&s->rt.workload_done, 1, __ATOMIC_RELEASE);
}

JNIEXPORT void JNICALL Java_org_apache_spark_shuffle_top_TopNative_abort
(JNIEnv *env, jclass cls, jlong handle)
{ (void)env; (void)cls; (void)handle; READ_LEASE(); abort_session(session); }

JNIEXPORT void JNICALL Java_org_apache_spark_shuffle_top_TopNative_close
(JNIEnv *env, jclass cls, jlong handle)
{
    (void)env; (void)cls; (void)handle;
    pthread_rwlock_rdlock(&lifecycle);
    abort_session(session);
    pthread_rwlock_unlock(&lifecycle);
    WRITE_LEASE();
    spark_session_t *s = session;
    if(!s) return;
    abort_session(s);
    for(int i = 0; i < s->thread_count; ++i) pthread_join(s->threads[i], NULL);
    /* The communication thread can still be leaving a closed reducer queue. */
    dpu_transport_stop(&s->rt);
    for(int i = 0; i < 32; ++i) if(s->mappers[i]) {
        spark_mapper_t *m = s->mappers[i];
        partitioner_destroy(&m->partitioner); mapper_compute_destroy(&m->compute);
        free(m->partition_counters); free(m->send_counters); free(m);
    }
    /* Only initialized queues are destroyed after a partial startup failure. */
    for(int i = 0; i < s->queue_count; ++i) block_queue_destroy(&s->rt.worker_queues[i]);
    free(s->rt.worker_queues); s->rt.worker_queues = NULL;
    destroy_runtime(&s->rt);
    free(s); session = NULL;
}

JNIEXPORT jint JNICALL Java_org_apache_spark_shuffle_top_TopNative_partition
(JNIEnv *env, jclass cls, jint key, jint value, jint reducers, jboolean distinct, jintArray bounds)
{
    (void)cls;
    if(reducers < 1) { fail(env, "Invalid reducer count"); return -1; }
    int n = bounds ? (*env)->GetArrayLength(env, bounds) : -1;
    if(n >= reducers) { fail(env, "Invalid boundary count"); return -1; }
    jint *p = bounds ? (*env)->GetIntArrayElements(env, bounds, NULL) : NULL;
    int r = spark_partition(key, value, reducers, distinct, p, n);
    if(p) (*env)->ReleaseIntArrayElements(env, bounds, p, JNI_ABORT);
    return r;
}
