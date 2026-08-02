/*
 * rnet_mr_test.c — shuffle-round simulation on top of RNET (push-only)
 *
 * Models one shuffle round between two nodes.  Each node runs M mapper
 * threads and N reducer threads.  Mappers generate per-reducer partitions
 * and push blocks to the remote peer.  Reducers receive blocks via the
 * RNET receive callback.
 *
 * Usage:
 *   ./rnet_mr_test <local_ip> <local_oob_port> <peer_ip> <peer_oob_port> \
 *                  <dev_name> <M> <N> <K> <block_size> [port_num]
 *
 *   M          : mappers per node
 *   N          : reducers per node
 *   K          : blocks per mapper->reducer partition
 *   block_size : RNET block size / slot size in bytes
 *   port_num   : optional RDMA port number (default auto)
 *
 * Each mapper pushes K blocks to each of the N reducers on the remote peer.
 * The last block per partition has RNET_FLAG_END_OF_PARTITION set.
 * Block payloads are deterministic and validated on receipt.
 */

#include <errno.h>
#include <pthread.h>
#include <sched.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "rnet.h"

#define MAX_THREADS        256
#define DEFAULT_OOB_PORT   7474
#define TEST_RNET_META_SIZE 48u

/* -------------------------------------------------------------------------
 * Block payload helpers
 * ---------------------------------------------------------------------- */

static size_t g_payload_cap;   /* max payload = block_size - RNET_META_SIZE */
static size_t g_fixed_payload_size;
static int    g_skip_payload_verify;
static int    g_M, g_N, g_K;
static size_t g_block_size;
static unsigned int g_startup_delay_sec = 2;
static uint32_t g_send_pool_blocks;
static uint32_t g_recv_slots_per_peer;
static uint32_t g_initial_credits;
static uint32_t g_send_queue_depth = 128;
static uint32_t g_recv_queue_depth = 128;
static uint32_t g_max_pending_per_peer = 256;

static size_t block_payload_size(int mid, int rid, int bid)
{
    uint32_t seed;

    if (g_fixed_payload_size > 0)
        return g_fixed_payload_size;
    if (g_payload_cap == 0)
        return 0;
    if (g_payload_cap <= 64)
        return g_payload_cap;

    seed = (uint32_t)(mid * 2654435761u) ^
           ((uint32_t)rid * 0x9e3779b9u) ^
           ((uint32_t)bid * 0x517cc1b7u);
    return 64u + (seed % (uint32_t)(g_payload_cap - 63u));
}

/* Deterministic byte pattern for payload validation */
static uint8_t expected_byte(int mid, int rid, int bid, int offset)
{
    return (uint8_t)((mid * 31) ^ (rid * 17) ^ (bid * 13) ^ offset);
}

static void fill_payload(void *buf, int mid, int rid, int bid, size_t len)
{
    uint8_t *p = buf;
    for (size_t i = 0; i < len; i++)
        p[i] = expected_byte(mid, rid, bid, (int)i);
}

static int validate_payload(const void *buf, int mid, int rid, int bid,
                             size_t len)
{
    const uint8_t *p = buf;
    for (size_t i = 0; i < len; i++) {
        if (p[i] != expected_byte(mid, rid, bid, (int)i))
            return EIO;
    }
    return 0;
}

/* -------------------------------------------------------------------------
 * Receiver state
 * ---------------------------------------------------------------------- */

struct reducer_partition {
    int      total_blocks;     /* = K, set when FIN block arrives */
    int      received_count;
    uint8_t *received_bitmap;  /* 1 bit per bid */
    int      done;             /* all blocks received */
};

struct reducer_state {
    int      reducer_id;
    struct reducer_partition *parts; /* indexed by mapper_id */
    pthread_mutex_t lock;
    atomic_int done_partitions;
};

static struct reducer_state *g_reducers;

/* -------------------------------------------------------------------------
 * Mapper state
 * ---------------------------------------------------------------------- */

struct mapper_state {
    int        mapper_id;
    atomic_int push_ack_count;
    atomic_int push_fail_count;
    atomic_int push_retry_count;
    atomic_int push_no_mem_count;
    atomic_int push_no_space_count;
    int        total_blocks;    /* = N * K */
};

static struct mapper_state *g_mappers;

/* -------------------------------------------------------------------------
 * Global test state
 * ---------------------------------------------------------------------- */

static char    g_local_ip[16];
static char    g_peer_ip[16];
static atomic_int g_stop_requested;
static atomic_int g_total_received_blocks;
static pthread_mutex_t g_error_lock = PTHREAD_MUTEX_INITIALIZER;
static char    g_error_msg[256];

static void record_failure(const char *fmt, ...)
{
    va_list ap;
    if (atomic_exchange(&g_stop_requested, 1))
        return;
    pthread_mutex_lock(&g_error_lock);
    va_start(ap, fmt);
    vsnprintf(g_error_msg, sizeof(g_error_msg), fmt, ap);
    va_end(ap);
    pthread_mutex_unlock(&g_error_lock);
}

static int has_failure(void)
{
    return atomic_load(&g_stop_requested) != 0;
}

static uint32_t parse_env_u32(const char *name, uint32_t fallback)
{
    const char *env = getenv(name);
    unsigned long long value;
    char *end = NULL;

    if (!env || !env[0])
        return fallback;

    errno = 0;
    value = strtoull(env, &end, 10);
    if (errno != 0 || !end || *end != '\0' || value > UINT32_MAX) {
        fprintf(stderr, "invalid %s=%s\n", name, env);
        exit(1);
    }
    return (uint32_t)value;
}

static void short_pause(useconds_t usec)
{
    usleep(usec);
}

/* -------------------------------------------------------------------------
 * RNET callbacks
 * ---------------------------------------------------------------------- */

/*
 * Push completion callback — called when the remote side has consumed
 * the block and returned the slot credit.
 */
static void push_complete_cb(int status, void *ctx)
{
    struct mapper_state *mapper = ctx;

    if (status != 0) {
        record_failure("push callback failed for mapper %d: status=%d",
                       mapper->mapper_id, status);
        atomic_fetch_add(&mapper->push_fail_count, 1);
    }
    atomic_fetch_add(&mapper->push_ack_count, 1);
}

/*
 * Receive callback — called when a block arrives from a remote mapper.
 */
static void recv_callback(int mid, int rid, int bid,
                           const void *payload, size_t payload_len,
                           uint32_t flags, const char *src_ip)
{
    struct reducer_state *reducer;
    struct reducer_partition *part;
    int rc;

    (void)src_ip;
    (void)flags;

    if (has_failure())
        return;

    if (rid < 0 || rid >= g_N || mid < 0 || mid >= g_M ||
        bid < 0 || bid >= g_K) {
        record_failure("recv: invalid mid=%d rid=%d bid=%d", mid, rid, bid);
        return;
    }

    /* Fast path: skip verification — just count blocks */
    if (g_skip_payload_verify) {
        atomic_fetch_add(&g_total_received_blocks, 1);
        return;
    }

    reducer = &g_reducers[rid];
    part = &reducer->parts[mid];

    /* Validate payload content */
    rc = validate_payload(payload, mid, rid, bid, payload_len);
    if (rc != 0) {
        record_failure("recv: payload mismatch mid=%d rid=%d bid=%d",
                       mid, rid, bid);
        return;
    }

    pthread_mutex_lock(&reducer->lock);

    /* Check for duplicate */
    if (part->received_bitmap[bid / 8] & (1u << (bid % 8))) {
        pthread_mutex_unlock(&reducer->lock);
        record_failure("recv: duplicate mid=%d rid=%d bid=%d", mid, rid, bid);
        return;
    }
    part->received_bitmap[bid / 8] |= (1u << (bid % 8));
    part->received_count++;

    /* Check for end-of-partition */
    if (flags & RNET_FLAG_END_OF_PARTITION) {
        if (part->total_blocks == 0) {
            part->total_blocks = bid + 1;
        } else if (part->total_blocks != bid + 1) {
            pthread_mutex_unlock(&reducer->lock);
            record_failure("recv: inconsistent total_blocks mid=%d rid=%d",
                           mid, rid);
            return;
        }
    }

    /* Check if partition is complete */
    if (!part->done && part->total_blocks > 0 &&
        part->received_count >= part->total_blocks) {
        part->done = 1;
        atomic_fetch_add(&reducer->done_partitions, 1);
    }

    pthread_mutex_unlock(&reducer->lock);
}

/* -------------------------------------------------------------------------
 * Mapper thread
 * ---------------------------------------------------------------------- */

static void *mapper_thread_fn(void *arg)
{
    struct mapper_state *mapper = arg;
    uint8_t *shared_payload = NULL;

    if (g_fixed_payload_size > 0 && g_skip_payload_verify) {
        shared_payload = calloc(1, g_fixed_payload_size);
        if (!shared_payload) {
            record_failure("calloc failed for mapper %d", mapper->mapper_id);
            return NULL;
        }
    }

    for (int rid = 0; rid < g_N && !has_failure(); rid++) {
        for (int bid = 0; bid < g_K && !has_failure(); bid++) {
            size_t payload_len = block_payload_size(mapper->mapper_id, rid, bid);
            uint32_t flags = (bid == g_K - 1) ? RNET_FLAG_END_OF_PARTITION : 0;
            uint8_t *payload_buf = NULL;
            int rc;

            /* Allocate temp buffer and fill payload */
            if (payload_len > 0) {
                if (shared_payload && payload_len == g_fixed_payload_size) {
                    payload_buf = shared_payload;
                } else {
                    payload_buf = malloc(payload_len);
                    if (!payload_buf) {
                        record_failure("malloc failed for mapper %d", mapper->mapper_id);
                        free(shared_payload);
                        return NULL;
                    }
                    fill_payload(payload_buf, mapper->mapper_id, rid, bid, payload_len);
                }
            }

            /* Push to remote peer (RNET copies internally) */
            rc = rnet_push(g_peer_ip,
                           mapper->mapper_id, rid, bid,
                           payload_buf, payload_len,
                           flags,
                           push_complete_cb, mapper);

            if (payload_buf && payload_buf != shared_payload)
                free(payload_buf);

            if (rc == ENOSPC || rc == ENOMEM) {
                /* Transient — yield and retry */
                atomic_fetch_add(&mapper->push_retry_count, 1);
                if (rc == ENOMEM)
                    atomic_fetch_add(&mapper->push_no_mem_count, 1);
                else
                    atomic_fetch_add(&mapper->push_no_space_count, 1);
                short_pause(50);
                bid--;
                continue;
            }
            if (rc != 0 && rc != EAGAIN) {
                record_failure("rnet_push failed for mapper %d rid=%d bid=%d: %s",
                               mapper->mapper_id, rid, bid, strerror(rc));
                return NULL;
            }
        }
    }

    /* Wait for all push completions */
    while (!has_failure() &&
           atomic_load(&mapper->push_ack_count) < mapper->total_blocks) {
        short_pause(1000);
    }

    if (!has_failure()) {
        fprintf(stderr,
               "[mapper %d] done: %d blocks pushed, %d acked, %d failed, "
               "%d retries (%d no_buf, %d queue_full)\n",
               mapper->mapper_id, mapper->total_blocks,
               atomic_load(&mapper->push_ack_count),
               atomic_load(&mapper->push_fail_count),
               atomic_load(&mapper->push_retry_count),
               atomic_load(&mapper->push_no_mem_count),
               atomic_load(&mapper->push_no_space_count));
    }

    free(shared_payload);
    return NULL;
}

/* -------------------------------------------------------------------------
 * Reducer thread — just waits for all partitions to complete
 * ---------------------------------------------------------------------- */

static void *reducer_thread_fn(void *arg)
{
    struct reducer_state *reducer = arg;

    while (!has_failure() &&
           atomic_load(&reducer->done_partitions) < g_M) {
        short_pause(1000);
    }

    if (!has_failure()) {
        fprintf(stderr, "[reducer %d] done: %d/%d mapper partitions complete\n",
               reducer->reducer_id,
               atomic_load(&reducer->done_partitions), g_M);
    }

    return NULL;
}

/* -------------------------------------------------------------------------
 * Init / cleanup
 * ---------------------------------------------------------------------- */

static int init_mapper_state(void)
{
    g_mappers = calloc((size_t)g_M, sizeof(*g_mappers));
    if (!g_mappers)
        return ENOMEM;

    for (int mid = 0; mid < g_M; mid++) {
        struct mapper_state *m = &g_mappers[mid];
        m->mapper_id = mid;
        m->total_blocks = g_N * g_K;
        atomic_init(&m->push_ack_count, 0);
        atomic_init(&m->push_fail_count, 0);
        atomic_init(&m->push_retry_count, 0);
        atomic_init(&m->push_no_mem_count, 0);
        atomic_init(&m->push_no_space_count, 0);
    }
    return 0;
}

static int init_reducer_state(void)
{
    if (g_skip_payload_verify)
        return 0;

    g_reducers = calloc((size_t)g_N, sizeof(*g_reducers));
    if (!g_reducers)
        return ENOMEM;

    for (int rid = 0; rid < g_N; rid++) {
        struct reducer_state *r = &g_reducers[rid];
        r->reducer_id = rid;
        r->parts = calloc((size_t)g_M, sizeof(*r->parts));
        if (!r->parts)
            return ENOMEM;

        pthread_mutex_init(&r->lock, NULL);
        atomic_init(&r->done_partitions, 0);

        for (int mid = 0; mid < g_M; mid++) {
            struct reducer_partition *p = &r->parts[mid];
            size_t bitmap_bytes = ((size_t)g_K + 7) / 8;
            p->received_bitmap = calloc(1, bitmap_bytes);
            if (!p->received_bitmap)
                return ENOMEM;
            p->total_blocks = 0;
            p->received_count = 0;
            p->done = 0;
        }
    }
    return 0;
}

static void free_state(void)
{
    if (g_reducers) {
        for (int rid = 0; rid < g_N; rid++) {
            struct reducer_state *r = &g_reducers[rid];
            if (r->parts) {
                for (int mid = 0; mid < g_M; mid++) {
                    free(r->parts[mid].received_bitmap);
                }
                free(r->parts);
            }
            pthread_mutex_destroy(&r->lock);
        }
        free(g_reducers);
        g_reducers = NULL;
    }

    free(g_mappers);
    g_mappers = NULL;
}

/* -------------------------------------------------------------------------
 * Usage / main
 * ---------------------------------------------------------------------- */

static void usage(const char *prog)
{
    fprintf(stderr,
            "Usage: %s <local_ip> <local_oob_port> <peer_ip> <peer_oob_port> "
            "<dev_name> <M> <N> <K> <block_size> [port_num]\n"
            "  M            : local mapper threads\n"
            "  N            : local reducer threads\n"
            "  K            : blocks per mapper->reducer partition\n"
            "  block_size   : RNET block/slot size in bytes\n"
            "  port_num     : optional RDMA port number (default auto)\n"
            "Environment overrides:\n"
            "  RNET_GID_INDEX, RNET_FIXED_PAYLOAD_BYTES, RNET_STARTUP_DELAY_SEC\n"
            "  RNET_SKIP_PAYLOAD_VERIFY\n"
            "  RNET_SEND_POOL_BLOCKS, RNET_RECV_SLOTS, RNET_INITIAL_CREDITS\n"
            "  RNET_SEND_QUEUE_DEPTH, RNET_RECV_QUEUE_DEPTH, RNET_MAX_PENDING_PER_PEER\n",
            prog);
}

int main(int argc, char *argv[])
{
    /* Ensure immediate output over SSH */
    setvbuf(stdout, NULL, _IONBF, 0);
    setvbuf(stderr, NULL, _IONBF, 0);
    const char *dev_name;
    uint16_t local_oob_port, peer_oob_port;
    uint8_t rdma_port = 0;
    int gid_index = RNET_GID_INDEX_AUTO;
    pthread_t mapper_threads[MAX_THREADS];
    pthread_t reducer_threads[MAX_THREADS];
    int mapper_count = 0, reducer_count = 0;
    struct timespec start_ts, end_ts;
    int rc;

    if (argc < 10 || argc > 11) {
        usage(argv[0]);
        return 1;
    }

    snprintf(g_local_ip, sizeof(g_local_ip), "%s", argv[1]);
    local_oob_port = (uint16_t)atoi(argv[2]);
    snprintf(g_peer_ip, sizeof(g_peer_ip), "%s", argv[3]);
    peer_oob_port = (uint16_t)atoi(argv[4]);
    dev_name = argv[5];

    g_M = atoi(argv[6]);
    g_N = atoi(argv[7]);
    g_K = atoi(argv[8]);
    g_block_size = (size_t)strtoull(argv[9], NULL, 10);

    if (argc == 11)
        rdma_port = (uint8_t)atoi(argv[10]);

    if (g_M <= 0 || g_N <= 0 || g_K <= 0 ||
        g_M > MAX_THREADS || g_N > MAX_THREADS) {
        usage(argv[0]);
        return 1;
    }

    if (g_block_size < TEST_RNET_META_SIZE + 64) {
        fprintf(stderr, "block_size must be at least %zu\n",
                (size_t)TEST_RNET_META_SIZE + 64);
        return 1;
    }

    g_payload_cap = g_block_size - TEST_RNET_META_SIZE;

    /* Environment overrides */
    {
        const char *env = getenv("RNET_GID_INDEX");
        if (env) gid_index = atoi(env);
    }
    g_fixed_payload_size = (size_t)parse_env_u32("RNET_FIXED_PAYLOAD_BYTES", 0);
    g_skip_payload_verify = (int)parse_env_u32("RNET_SKIP_PAYLOAD_VERIFY", 0);
    g_startup_delay_sec = parse_env_u32("RNET_STARTUP_DELAY_SEC", g_startup_delay_sec);
    if (g_fixed_payload_size > g_payload_cap) {
        fprintf(stderr, "RNET_FIXED_PAYLOAD_BYTES=%zu exceeds payload cap %zu\n",
                g_fixed_payload_size, g_payload_cap);
        return 1;
    }

    /* Determine pool sizes */
    g_send_pool_blocks = (uint32_t)((g_M * g_N * g_K) / 4);
    if (g_send_pool_blocks < 64) g_send_pool_blocks = 64;
    if (g_send_pool_blocks > 512) g_send_pool_blocks = 512;

    g_recv_slots_per_peer = (uint32_t)(g_M * g_K / 2);
    if (g_recv_slots_per_peer < 16) g_recv_slots_per_peer = 16;
    if (g_recv_slots_per_peer > 256) g_recv_slots_per_peer = 256;

    g_initial_credits = g_recv_slots_per_peer / 2;
    if (g_initial_credits < 4) g_initial_credits = 4;
    if (g_initial_credits > g_recv_slots_per_peer)
        g_initial_credits = g_recv_slots_per_peer;

    g_send_pool_blocks = parse_env_u32("RNET_SEND_POOL_BLOCKS", g_send_pool_blocks);
    g_recv_slots_per_peer = parse_env_u32("RNET_RECV_SLOTS", g_recv_slots_per_peer);
    g_send_queue_depth = parse_env_u32("RNET_SEND_QUEUE_DEPTH", g_send_queue_depth);
    g_recv_queue_depth = parse_env_u32("RNET_RECV_QUEUE_DEPTH", g_recv_queue_depth);
    g_max_pending_per_peer = parse_env_u32("RNET_MAX_PENDING_PER_PEER",
                                           g_max_pending_per_peer);
    g_initial_credits = parse_env_u32("RNET_INITIAL_CREDITS", g_initial_credits);

    if (g_initial_credits > g_recv_slots_per_peer)
        g_initial_credits = g_recv_slots_per_peer;
    if (g_initial_credits > g_send_queue_depth)
        g_initial_credits = g_send_queue_depth;

    fprintf(stderr, "=== RNET Shuffle Test (push-only) ===\n");
    fprintf(stderr, "local_ip   : %s\n", g_local_ip);
    fprintf(stderr, "local_oob  : %u\n", local_oob_port);
    fprintf(stderr, "peer_ip    : %s\n", g_peer_ip);
    fprintf(stderr, "peer_oob   : %u\n", peer_oob_port);
    fprintf(stderr, "device     : %s\n", dev_name);
    if (rdma_port) fprintf(stderr, "rdma_port  : %u\n", rdma_port);
    fprintf(stderr, "M=%d N=%d K=%d  block_size=%zu  payload_cap=%zu\n",
           g_M, g_N, g_K, g_block_size, g_payload_cap);
    if (g_fixed_payload_size > 0)
        fprintf(stderr, "fixed_payload : %zu bytes\n", g_fixed_payload_size);
    fprintf(stderr, "skip_verify   : %s\n", g_skip_payload_verify ? "true" : "false");
    fprintf(stderr, "startup_delay : %u s\n", g_startup_delay_sec);
    fprintf(stderr,
           "RNET: send_blocks=%u  recv_slots=%u  initial_credits=%u  "
           "sq_depth=%u  rq_depth=%u  max_pending=%u\n",
           g_send_pool_blocks, g_recv_slots_per_peer, g_initial_credits,
           g_send_queue_depth, g_recv_queue_depth, g_max_pending_per_peer);

    /* Init test state */
    rc = init_mapper_state();
    if (rc) {
        fprintf(stderr, "init_mapper_state failed: %s\n", strerror(rc));
        free_state();
        return 1;
    }

    rc = init_reducer_state();
    if (rc) {
        fprintf(stderr, "init_reducer_state failed: %s\n", strerror(rc));
        free_state();
        return 1;
    }

    /* Init RNET */
    {
        struct rnet_config cfg = {
            .node_id            = 0,
            .local_ip           = g_local_ip,
            .dev_name           = dev_name,
            .port_num           = rdma_port,
            .oob_listen_port    = local_oob_port,
            .gid_index          = gid_index,
            .block_size         = (uint32_t)g_block_size,
            .send_pool_blocks   = g_send_pool_blocks,
            .recv_slots_per_peer = g_recv_slots_per_peer,
            .initial_credits    = g_initial_credits,
            .send_queue_depth   = g_send_queue_depth,
            .recv_queue_depth   = g_recv_queue_depth,
            .max_pending_per_peer = g_max_pending_per_peer,
        };

        rc = rnet_init(&cfg);
        if (rc) {
            fprintf(stderr, "rnet_init failed: %s\n", strerror(rc));
            free_state();
            return 1;
        }
    }

    /* Register peer and set callback */
    rnet_register_peer(g_peer_ip, peer_oob_port);
    rnet_set_recv_callback(recv_callback);

    /* Start RNET (spawns threads) */
    rc = rnet_start();
    if (rc) {
        fprintf(stderr, "rnet_start failed: %s\n", strerror(rc));
        rnet_shutdown();
        free_state();
        return 1;
    }

    atomic_init(&g_stop_requested, 0);
    atomic_init(&g_total_received_blocks, 0);

    /* Wait a moment for OOB connection setup */
    sleep(g_startup_delay_sec);

    fprintf(stderr, "\n--- Starting shuffle round ---\n");
    clock_gettime(CLOCK_MONOTONIC, &start_ts);

    /* Launch mapper threads (senders) */
    for (int i = 0; i < g_M; i++) {
        if (pthread_create(&mapper_threads[i], NULL,
                           mapper_thread_fn, &g_mappers[i]) != 0) {
            record_failure("pthread_create mapper %d failed", i);
            break;
        }
        mapper_count++;
    }

    /* Launch reducer threads (receivers) */
    if (!g_skip_payload_verify) {
        for (int j = 0; j < g_N; j++) {
            if (pthread_create(&reducer_threads[j], NULL,
                               reducer_thread_fn, &g_reducers[j]) != 0) {
                record_failure("pthread_create reducer %d failed", j);
                break;
            }
            reducer_count++;
        }
    }

    /* Wait for all threads */
    for (int i = 0; i < mapper_count; i++)
        pthread_join(mapper_threads[i], NULL);
    for (int j = 0; j < reducer_count; j++)
        pthread_join(reducer_threads[j], NULL);

    clock_gettime(CLOCK_MONOTONIC, &end_ts);

    /* Give the peer time to push its data before we shut down RNET.
     * This ensures bidirectional data flow completes. */
    {
        int expected_from_peer = g_M * g_N * g_K;
        for (int wait_ms = 0; wait_ms < 30000; wait_ms += 100) {
            int got = g_skip_payload_verify
                ? atomic_load(&g_total_received_blocks)
                : expected_from_peer; /* reducer threads already verified */
            if (got >= expected_from_peer)
                break;
            usleep(100000);  /* 100ms */
            /* Update end timestamp while waiting */
            clock_gettime(CLOCK_MONOTONIC, &end_ts);
        }
    }

    /* Shutdown RNET */
    rnet_shutdown();

    if (has_failure()) {
        pthread_mutex_lock(&g_error_lock);
        fprintf(stderr, "\nTEST FAILED: %s\n",
                g_error_msg[0] ? g_error_msg : "unspecified error");
        pthread_mutex_unlock(&g_error_lock);
        free_state();
        return 1;
    }

    fprintf(stderr, "\n--- Shuffle round completed ---\n");

    /* Verify all blocks received */
    int total_expected = g_M * g_N * g_K;
    int total_received = 0;
    if (g_skip_payload_verify) {
        total_received = atomic_load(&g_total_received_blocks);
    } else {
        for (int rid = 0; rid < g_N; rid++) {
            for (int mid = 0; mid < g_M; mid++) {
                struct reducer_partition *p = &g_reducers[rid].parts[mid];
                total_received += p->received_count;
                if (p->received_count != g_K) {
                    fprintf(stderr, "WARNING: partition mid=%d rid=%d: "
                            "received %d/%d blocks\n",
                            mid, rid, p->received_count, g_K);
                }
            }
        }
    }
    fprintf(stderr, "Blocks expected: %d  received: %d\n", total_expected, total_received);

    /* Compute goodput */
    {
        double elapsed = (double)(end_ts.tv_sec - start_ts.tv_sec) +
                         (double)(end_ts.tv_nsec - start_ts.tv_nsec) / 1e9;
        size_t total_data = 0;
        int total_retries = 0;
        int total_no_mem = 0;
        int total_no_space = 0;

        for (int mid = 0; mid < g_M; mid++) {
            for (int rid = 0; rid < g_N; rid++) {
                for (int bid = 0; bid < g_K; bid++) {
                    size_t pl = block_payload_size(mid, rid, bid);
                    total_data += TEST_RNET_META_SIZE + pl;
                }
            }
        }

        double goodput_mbps = (elapsed > 0.0)
            ? ((double)total_data * 8.0 / elapsed / 1000000.0)
            : 0.0;
        double goodput_mibs = goodput_mbps / 8.0;

        fprintf(stderr, "\n== RESULTS ==\n");
        fprintf(stderr, "elapsed       : %.3f s\n", elapsed);
        fprintf(stderr, "data_sent     : %zu bytes (%.2f MiB)\n",
               total_data, (double)total_data / (1024.0 * 1024.0));
        fprintf(stderr, "total_goodput : %.2f Mbps  (%.2f MiB/s)\n",
               goodput_mbps, goodput_mibs);
        for (int mid = 0; mid < g_M; mid++) {
            total_retries += atomic_load(&g_mappers[mid].push_retry_count);
            total_no_mem += atomic_load(&g_mappers[mid].push_no_mem_count);
            total_no_space += atomic_load(&g_mappers[mid].push_no_space_count);
        }
        fprintf(stderr,
               "backpressure  : retries=%d no_buf=%d queue_full=%d\n",
               total_retries, total_no_mem, total_no_space);

        /* Per-mapper goodput */
        if (g_M > 0) {
            fprintf(stderr, "\nPer-mapper goodput:\n");
            for (int mid = 0; mid < g_M; mid++) {
                size_t mapper_data = 0;
                for (int rid = 0; rid < g_N; rid++) {
                    for (int bid = 0; bid < g_K; bid++) {
                        size_t pl = block_payload_size(mid, rid, bid);
                        mapper_data += TEST_RNET_META_SIZE + pl;
                    }
                }
                double mapper_mbps = (elapsed > 0.0)
                    ? ((double)mapper_data * 8.0 / elapsed / 1000000.0)
                    : 0.0;
                fprintf(stderr,
                       "  mapper %d : %zu bytes (%.2f MiB)  %.2f Mbps (%.2f MiB/s)"
                       " retries=%d no_buf=%d queue_full=%d\n",
                       mid, mapper_data,
                       (double)mapper_data / (1024.0 * 1024.0),
                       mapper_mbps, mapper_mbps / 8.0,
                       atomic_load(&g_mappers[mid].push_retry_count),
                       atomic_load(&g_mappers[mid].push_no_mem_count),
                       atomic_load(&g_mappers[mid].push_no_space_count));
            }
        }
    }

    free_state();
    return 0;
}
