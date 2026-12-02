/*
 * rnet.c — Core RNET library: lifecycle, push, TX scheduler,
 *           completion processing, callback dispatch.
 *
 * Push-based RDMA shuffle communication.
 * Data path: RDMA_WRITE_WITH_IMM (imm = slot_id)
 * Control path: TCP/OOB for bootstrap, RDMA SEND/RECV for credit return.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <time.h>
#include <sched.h>
#include <pthread.h>
#include <arpa/inet.h>

#include <rnet/rnet_internal.h>

/* -------------------------------------------------------------------------
 * Helpers
 * ---------------------------------------------------------------------- */

void rnet_pin_thread_to_cpu(int cpu)
{
#ifdef __linux__
    cpu_set_t set;

    if (cpu < 0)
        return;

    CPU_ZERO(&set);
    CPU_SET((unsigned int)cpu, &set);
    pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
#else
    (void)cpu;
#endif
}

static uint16_t lookup_peer_oob_port(const char *peer_ip)
{
    for (int i = 0; i < g_rnet.num_peers; i++) {
        if (strcmp(g_rnet.peers[i].ip, peer_ip) == 0)
            return g_rnet.peers[i].oob_port;
    }
    return g_rnet.cfg.oob_listen_port;  /* fallback */
}

/* Find an initiator connection by peer IP */
static struct rnet_conn *find_initiator_conn(const char *peer_ip)
{
    uint32_t h = rnet_hash_ip(peer_ip);
    struct rnet_conn *c;

    pthread_mutex_lock(&g_rnet.conn_lock);
    c = g_rnet.conn_table[h];
    while (c) {
        if (strcmp(c->peer_ip, peer_ip) == 0 && c->is_initiator)
            break;
        c = c->hash_next;
    }
    pthread_mutex_unlock(&g_rnet.conn_lock);
    return c;
}

/* Find a connection by QP number (iterates all buckets) */
static struct rnet_conn *find_conn_by_qpn(uint32_t qpn)
{
    for (int b = 0; b < RNET_CONN_HASH_SIZE; b++) {
        struct rnet_conn *c;
        pthread_mutex_lock(&g_rnet.conn_lock);
        c = g_rnet.conn_table[b];
        while (c) {
            if (c->qp && c->qp->qp_num == qpn) {
                pthread_mutex_unlock(&g_rnet.conn_lock);
                return c;
            }
            c = c->hash_next;
        }
        pthread_mutex_unlock(&g_rnet.conn_lock);
    }
    return NULL;
}

/* Find the receive ring index for a given peer IP */
static int find_recv_ring_idx(const char *peer_ip)
{
    for (int i = 0; i < g_rnet.num_peers; i++) {
        if (strcmp(g_rnet.peers[i].ip, peer_ip) == 0)
            return i;
    }
    return -1;
}

/* -------------------------------------------------------------------------
 * Scheduler wake-up
 * ---------------------------------------------------------------------- */

static pthread_mutex_t  g_sched_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t   g_sched_cond  = PTHREAD_COND_INITIALIZER;

static uint64_t rnet_monotonic_ns(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * UINT64_C(1000000000) + (uint64_t)ts.tv_nsec;
}

/* Caller holds observation_lock. Include the unfinished interval in reads. */
static void rnet_observation_advance(uint64_t now)
{
    struct rnet_observation *o = &g_rnet.observation;
    uint64_t elapsed = now - o->timestamp_ns;
    if (o->pending_blocks) o->busy_ns += elapsed;
    if (o->queued_blocks) o->backlogged_ns += elapsed;
    o->timestamp_ns = now;
}

static void rnet_apply_requested_rate(void)
{
    if (!g_rnet.cfg.detailed_observation) return;
    uint64_t rate = atomic_load_explicit(&g_rnet.requested_rate, memory_order_acquire);
    if (rate == g_rnet.cfg.rate_limit_bytes_per_sec) return;
    uint64_t now = rnet_monotonic_ns();
    long double tokens = g_rnet.rate_tokens + (long double)(now - g_rnet.rate_last_ns) *
        g_rnet.cfg.rate_limit_bytes_per_sec / 1000000000.0L;
    g_rnet.rate_tokens = tokens < g_rnet.cfg.rate_limit_burst_bytes ? tokens :
        (long double)g_rnet.cfg.rate_limit_burst_bytes;
    g_rnet.rate_last_ns = now;
    g_rnet.cfg.rate_limit_bytes_per_sec = rate;
    pthread_mutex_lock(&g_rnet.observation_lock);
    g_rnet.observation.applied_rate_bytes_per_sec = rate;
    g_rnet.observation.applied_rate_ns = now;
    pthread_mutex_unlock(&g_rnet.observation_lock);
}

static int rnet_rate_try_consume(uint32_t amount, uint64_t *wait_ns)
{
    uint64_t now;
    uint64_t elapsed;
    long double deficit;
    long double refill;

    *wait_ns = 0;
    if (g_rnet.cfg.rate_limit_bytes_per_sec == 0)
        return 1;

    now = rnet_monotonic_ns();
    elapsed = now - g_rnet.rate_last_ns;
    refill = ((long double)elapsed *
              (long double)g_rnet.cfg.rate_limit_bytes_per_sec) /
             1000000000.0L;
    g_rnet.rate_tokens += refill;
    if (g_rnet.rate_tokens > (long double)g_rnet.cfg.rate_limit_burst_bytes)
        g_rnet.rate_tokens = (long double)g_rnet.cfg.rate_limit_burst_bytes;
    g_rnet.rate_last_ns = now;

    if (g_rnet.rate_tokens >= (long double)amount) {
        g_rnet.rate_tokens -= (long double)amount;
        return 1;
    }

    deficit = (long double)amount - g_rnet.rate_tokens;
    *wait_ns = (uint64_t)((deficit * 1000000000.0L) /
                          (long double)g_rnet.cfg.rate_limit_bytes_per_sec);
    if (*wait_ns == 0)
        *wait_ns = 1;
    return 0;
}

static void rnet_rate_refund(uint32_t amount)
{
    if (g_rnet.cfg.rate_limit_bytes_per_sec == 0)
        return;
    g_rnet.rate_tokens += (long double)amount;
    if (g_rnet.rate_tokens > (long double)g_rnet.cfg.rate_limit_burst_bytes)
        g_rnet.rate_tokens = (long double)g_rnet.cfg.rate_limit_burst_bytes;
}

static void rnet_pending_release(struct rnet_send_task *task)
{
    if (task != NULL && task->pending_accounted) {
        if (g_rnet.cfg.detailed_observation) {
            pthread_mutex_lock(&g_rnet.observation_lock);
            rnet_observation_advance(rnet_monotonic_ns());
            struct rnet_observation *o = &g_rnet.observation;
            --o->pending_blocks;
            o->pending_payload_bytes -= task->monitored_len;
            if (!task->observation_posted) --o->queued_blocks;
            if (task->credit_returned) {
                o->completed_payload_bytes += task->monitored_len;
                o->completed_transfer_bytes += task->total_len;
            }
            pthread_mutex_unlock(&g_rnet.observation_lock);
        }
        task->pending_accounted = 0;
        atomic_fetch_sub_explicit(&g_rnet.pending_bytes, task->total_len,
                                  memory_order_relaxed);
        if (!g_rnet.cfg.disable_monitoring)
            atomic_fetch_sub_explicit(&g_rnet.pending_payload_bytes,
                task->monitored_len, memory_order_relaxed);
    }
}

void rnet_sched_wake(void)
{
    pthread_mutex_lock(&g_sched_mutex);
    pthread_cond_signal(&g_sched_cond);
    pthread_mutex_unlock(&g_sched_mutex);
}
/* -------------------------------------------------------------------------
 * Connection management
 * ---------------------------------------------------------------------- */

/*
 * Get or create the initiator connection for peer_ip.
 * This is the QP(src=us -> dst=peer).
 */
struct rnet_conn *rnet_get_or_create_initiator_conn(const char *peer_ip)
{
    struct rnet_conn *conn;
    uint32_t h;

    conn = find_initiator_conn(peer_ip);
    if (conn)
        return conn;

    /* Allocate with flexible inflight array */
    size_t alloc_sz = sizeof(*conn) +
                      g_rnet.cfg.send_queue_depth * sizeof(struct rnet_send_task *);
    conn = calloc(1, alloc_sz);
    if (!conn)
        return NULL;

    strncpy(conn->peer_ip, peer_ip, sizeof(conn->peer_ip) - 1);
    conn->peer_oob_port    = lookup_peer_oob_port(peer_ip);
    conn->is_initiator     = 1;
    conn->state            = CONN_DISCONNECTED;
    conn->oob_fd           = -1;
    conn->retry_backoff_sec = 1;
    conn->local_epoch      = 1;
    atomic_init(&conn->sent_bytes, 0);
    pthread_mutex_init(&conn->lock, NULL);

    h = rnet_hash_ip(peer_ip);
    pthread_mutex_lock(&g_rnet.conn_lock);
    /* Double-check under lock */
    struct rnet_conn *existing = g_rnet.conn_table[h];
    while (existing) {
        if (strcmp(existing->peer_ip, peer_ip) == 0 && existing->is_initiator) {
            pthread_mutex_unlock(&g_rnet.conn_lock);
            pthread_mutex_destroy(&conn->lock);
            free(conn);
            return existing;
        }
        existing = existing->hash_next;
    }
    conn->hash_next = g_rnet.conn_table[h];
    g_rnet.conn_table[h] = conn;
    pthread_mutex_unlock(&g_rnet.conn_lock);

    return conn;
}

/*
 * Find acceptor connection by peer IP (passive side).
 */
struct rnet_conn *rnet_find_acceptor_conn(const char *peer_ip)
{
    uint32_t h = rnet_hash_ip(peer_ip);
    struct rnet_conn *c;

    pthread_mutex_lock(&g_rnet.conn_lock);
    c = g_rnet.conn_table[h];
    while (c) {
        if (strcmp(c->peer_ip, peer_ip) == 0 && !c->is_initiator)
            break;
        c = c->hash_next;
    }
    pthread_mutex_unlock(&g_rnet.conn_lock);
    return c;
}

/* A posted WRITE may already have reached the peer when its QP fails.  RNET
 * deliberately does not replay it: callers receive an error and can decide
 * whether their operation is idempotent.  Tasks still on send_head were
 * never posted and remain queued for a later connection attempt. */
void rnet_connection_fail(struct rnet_conn *conn, int status)
{
    struct rnet_send_task *failed = NULL;

    if (!conn)
        return;

    pthread_mutex_lock(&conn->lock);
    if (conn->state == CONN_CLOSED) {
        pthread_mutex_unlock(&conn->lock);
        return;
    }

    conn->state = CONN_ERROR;
    conn->needs_drain = conn->send_head != NULL;
    conn->remote_free_credits = 0;
    conn->sq_posted = 0;
    conn->have_local_cqe_seq = 0;

    for (uint32_t i = 0; i < g_rnet.cfg.send_queue_depth; i++) {
        struct rnet_send_task *task = conn->inflight[i];
        if (!task)
            continue;
        conn->inflight[i] = NULL;
        task->state = TASK_FAILED;
        task->next = failed;
        failed = task;
    }
    if (conn->task_by_slot)
        memset(conn->task_by_slot, 0,
               conn->remote_ring_num_slots * sizeof(*conn->task_by_slot));
    if (conn->remote_slot_bitmap)
        memset(conn->remote_slot_bitmap, 0,
               ((conn->remote_ring_num_slots + 63) / 64) *
               sizeof(*conn->remote_slot_bitmap));
    pthread_mutex_unlock(&conn->lock);

    while (failed) {
        struct rnet_send_task *task = failed;
        failed = task->next;
        rnet_pending_release(task);
        if (task->send_buf)
            rnet_send_pool_free(&g_rnet.send_pool, task->send_buf);
        if (!task->cb_fired && task->cb) {
            task->cb_fired = 1;
            task->cb(status ? status : EIO, task->cb_ctx);
        }
        free(task);
    }
    rnet_sched_wake();
}

/* -------------------------------------------------------------------------
 * TX scheduler: dispatch pending sends when QP is ready and credits exist
 * ---------------------------------------------------------------------- */

/* Connect or retry connection to peer */
static void sched_connect(struct rnet_conn *conn)
{
    time_t now = time(NULL);


    if (conn->state == CONN_ERROR &&
        now - conn->last_retry_time < conn->retry_backoff_sec)
        return;  /* backoff */

    /* Tear down previous state */
    if (conn->oob_fd >= 0) {
        /* epoll removal handled by oob event handler on close */
        close(conn->oob_fd);
        conn->oob_fd = -1;
        conn->oob_registered = 0;
    }
    rnet_destroy_qp(conn);

    conn->state = CONN_CONNECTING;
    conn->last_retry_time = now;
    conn->peer_epoch = 0;
    if (++conn->local_epoch == 0)
        conn->local_epoch = 1;

    /* Create QP and connect */
    if (rnet_create_qp(conn) != 0) {
        conn->state = CONN_ERROR;
        if (conn->retry_backoff_sec < 60)
            conn->retry_backoff_sec *= 2;
        if (conn->retry_backoff_sec > 60)
            conn->retry_backoff_sec = 60;
        return;
    }

    int ret = rnet_oob_connect(conn);
    if (ret == EINPROGRESS)
        return;
    if (ret != 0) {
        rnet_destroy_qp(conn);
        conn->state = CONN_ERROR;
        if (conn->retry_backoff_sec < 60)
            conn->retry_backoff_sec *= 2;
        if (conn->retry_backoff_sec > 60)
            conn->retry_backoff_sec = 60;
        return;
    }

    /* Success — connection is now CONNECTED with credits */
    conn->retry_backoff_sec = 1;

    /* If there are pending sends, mark for drain */
    pthread_mutex_lock(&conn->lock);
    if (conn->send_head)
        conn->needs_drain = 1;
    pthread_mutex_unlock(&conn->lock);
}

/* Try to dispatch one pending send on a connected initiator QP */
static int dispatch_one_send(struct rnet_conn *conn, uint64_t *rate_wait_ns)
{
    struct rnet_send_task *task = NULL;
    uint32_t slot_id;
    uint64_t remote_addr;
    unsigned int send_flags = 0;

    if (conn->state != CONN_CONNECTED)
        return 0;
    if (!conn->is_initiator)
        return 0;

    pthread_mutex_lock(&conn->lock);

    if (!conn->send_head) {
        conn->needs_drain = 0;
        pthread_mutex_unlock(&conn->lock);
        return 0;
    }

    if (conn->sq_posted >= g_rnet.cfg.send_queue_depth - 1) {
        conn->needs_drain = 1;
        pthread_mutex_unlock(&conn->lock);
        return 0;
    }

    /* Check credit availability */
    if (conn->remote_free_credits == 0) {
        conn->needs_drain = 1;  /* still has work */
        pthread_mutex_unlock(&conn->lock);
        return 0;
    }

    if (!rnet_rate_try_consume(conn->send_head->total_len, rate_wait_ns)) {
        conn->needs_drain = 1;
        pthread_mutex_unlock(&conn->lock);
        return 0;
    }

    /* Dequeue task */
    task = conn->send_head;
    conn->send_head = task->next;
    if (!conn->send_head)
        conn->send_tail = NULL;
    conn->send_depth--;

    if (!conn->send_head)
        conn->needs_drain = 0;

    /* Allocate a remote slot using credit bitmap */
    slot_id = conn->remote_ring_num_slots;  /* sentinel = not found */
    if (conn->remote_slot_bitmap) {
        uint32_t start = conn->remote_next_slot;
        uint32_t nslots = conn->remote_ring_num_slots;
        for (uint32_t off = 0; off < nslots; off++) {
            uint32_t sid = (start + off) % nslots;
            uint64_t mask = 1ULL << (sid % 64);
            if (conn->remote_slot_bitmap[sid / 64] & mask) {
                conn->remote_slot_bitmap[sid / 64] &= ~mask;  /* claim */
                slot_id = sid;
                conn->remote_next_slot = (sid + 1) % nslots;
                break;
            }
        }
    }
    if (slot_id >= conn->remote_ring_num_slots) {
        /* No available slot (shouldn't happen if credits > 0) */
        task->next = conn->send_head;
        conn->send_head = task;
        if (!conn->send_tail)
            conn->send_tail = task;
        conn->send_depth++;
        conn->needs_drain = 1;
        rnet_rate_refund(task->total_len);
        pthread_mutex_unlock(&conn->lock);
        return 0;
    }
    conn->remote_free_credits--;

    /* Assign seq and record in in-flight table */
    task->seq = conn->send_seq++;
    task->remote_slot = slot_id;
    task->state = TASK_POSTED;
    conn->inflight[task->seq % g_rnet.cfg.send_queue_depth] = task;
    if (conn->task_by_slot && slot_id < conn->remote_ring_num_slots)
        conn->task_by_slot[slot_id] = task;
    conn->sq_posted++;

    conn->sig_counter++;
    if (conn->sig_counter >= RNET_SIG_INTERVAL || conn->send_head == NULL) {
        send_flags = IBV_SEND_SIGNALED;
        conn->sig_counter = 0;
    }

    pthread_mutex_unlock(&conn->lock);

    /* Compute remote address for this slot */
    remote_addr = conn->remote_ring_base +
                  (uint64_t)slot_id * conn->remote_ring_slot_size;

    /* Post RDMA_WRITE_WITH_IMM */
    uint32_t imm = rnet_imm_encode(conn->local_epoch, slot_id);
    uint64_t wr_id = (uint64_t)task->seq;
    /* A completion can retire task as soon as the post succeeds. */
    uint32_t posted_len = task->total_len;
    uint32_t monitored_len = task->monitored_len;
    if (g_rnet.cfg.detailed_observation)
        pthread_mutex_lock(&g_rnet.observation_lock);
    int ret = rnet_post_write_imm(conn,
                                   task->send_buf,
                                   task->total_len,
                                   g_rnet.send_pool.mr->lkey,
                                   remote_addr,
                                   conn->remote_ring_rkey,
                                   imm,
                                   wr_id,
                                   send_flags);
    if (g_rnet.cfg.detailed_observation) {
        rnet_observation_advance(rnet_monotonic_ns());
        if (!ret) {
            task->observation_posted = 1;
            --g_rnet.observation.queued_blocks;
            g_rnet.observation.posted_payload_bytes += monitored_len;
            g_rnet.observation.posted_transfer_bytes += posted_len;
        }
        pthread_mutex_unlock(&g_rnet.observation_lock);
    }
    if (ret) {
        int fatal = ret != ENOMEM && ret != EAGAIN;
        fprintf(stderr, "rnet: post_write_imm failed for %s slot %u: %s\n",
                conn->peer_ip, slot_id, strerror(ret));
        /* Put task back and release the remote slot/credit. */
        pthread_mutex_lock(&conn->lock);
        task->next = conn->send_head;
        conn->send_head = task;
        if (!conn->send_tail)
            conn->send_tail = task;
        conn->send_depth++;
        conn->inflight[task->seq % g_rnet.cfg.send_queue_depth] = NULL;
        if (conn->sq_posted > 0)
            conn->sq_posted--;
        task->state = TASK_QUEUED;
        /* Release the slot back to available */
        if (conn->remote_slot_bitmap &&
            slot_id < conn->remote_ring_num_slots) {
            uint64_t mask = 1ULL << (slot_id % 64);
            conn->remote_slot_bitmap[slot_id / 64] |= mask;
        }
        conn->remote_free_credits++;
        conn->needs_drain = 1;
        pthread_mutex_unlock(&conn->lock);
        rnet_rate_refund(task->total_len);
        if (fatal)
            rnet_connection_fail(conn, ret);
        else
            rnet_sched_wake();
        return 0;
    } else {
        /* This is the outgoing RDMA gate: ibv_post_send accepted the write. */
        atomic_fetch_add_explicit(&conn->sent_bytes, posted_len,
                                  memory_order_relaxed);
        atomic_fetch_add_explicit(&g_rnet.sent_bytes, posted_len,
                                  memory_order_relaxed);
        if (!g_rnet.cfg.disable_monitoring)
            atomic_fetch_add_explicit(&g_rnet.sent_payload_bytes, monitored_len,
                                      memory_order_relaxed);
    }
    return 1;
}

/* TX scheduler loop */
static void *rnet_tx_sched_loop(void *arg)
{
    int cursor = 0;
    struct timespec ts;
    (void)arg;

    rnet_pin_thread_to_cpu(g_rnet.cfg.rnet_thread_cpu);

    while (g_rnet.running) {
        rnet_apply_requested_rate();
        int did_work = 0;
        int had_work_queued = 0;
        uint64_t limiter_wait_ns = UINT64_MAX;

        /* Phase 1: handle connections needing (re)connect */
        for (int i = 0; i < RNET_CONN_HASH_SIZE; i++) {
            int b = (cursor + i) % RNET_CONN_HASH_SIZE;
            struct rnet_conn *c;

            pthread_mutex_lock(&g_rnet.conn_lock);
            c = g_rnet.conn_table[b];
            pthread_mutex_unlock(&g_rnet.conn_lock);

            while (c) {
                if (c->is_initiator &&
                    (c->state == CONN_DISCONNECTED ||
                     c->state == CONN_ERROR)) {
                    sched_connect(c);
                    did_work = 1;
                }
                c = c->hash_next;
            }
        }

        /* Phase 2: dispatch pending sends */
        for (int i = 0; i < RNET_CONN_HASH_SIZE; i++) {
            int b = (cursor + i) % RNET_CONN_HASH_SIZE;
            struct rnet_conn *c;

            pthread_mutex_lock(&g_rnet.conn_lock);
            c = g_rnet.conn_table[b];
            pthread_mutex_unlock(&g_rnet.conn_lock);

            while (c) {
                if (c->is_initiator && c->state == CONN_CONNECTED &&
                    c->needs_drain) {
                    uint64_t one_wait_ns = 0;
                    had_work_queued = 1;
                    if (dispatch_one_send(c, &one_wait_ns))
                        did_work = 1;
                    else if (one_wait_ns > 0 && one_wait_ns < limiter_wait_ns)
                        limiter_wait_ns = one_wait_ns;
                }
                c = c->hash_next;
            }
        }

        cursor = (cursor + 1) % RNET_CONN_HASH_SIZE;

        if (!did_work) {
            uint64_t wait_ns = (limiter_wait_ns == UINT64_MAX) ?
                UINT64_C(1000000000) : limiter_wait_ns;
            uint64_t before_ns = g_rnet.cfg.disable_monitoring ? 0 : rnet_monotonic_ns();
            pthread_mutex_lock(&g_sched_mutex);
            if (g_rnet.cfg.detailed_observation &&
                atomic_load_explicit(&g_rnet.requested_rate, memory_order_acquire) !=
                g_rnet.cfg.rate_limit_bytes_per_sec) {
                pthread_mutex_unlock(&g_sched_mutex);
                continue;
            }
            clock_gettime(CLOCK_REALTIME, &ts);
            ts.tv_sec += (time_t)(wait_ns / UINT64_C(1000000000));
            ts.tv_nsec += (long)(wait_ns % UINT64_C(1000000000));
            if (ts.tv_nsec >= 1000000000L) {
                ++ts.tv_sec;
                ts.tv_nsec -= 1000000000L;
            }
            pthread_cond_timedwait(&g_sched_cond, &g_sched_mutex, &ts);
            pthread_mutex_unlock(&g_sched_mutex);
            uint64_t slept_ns = g_rnet.cfg.disable_monitoring ? 0 :
                rnet_monotonic_ns() - before_ns;
            if (!g_rnet.cfg.disable_monitoring && limiter_wait_ns != UINT64_MAX) {
                atomic_fetch_add_explicit(&g_rnet.rate_limit_wait_ns,
                    slept_ns, memory_order_relaxed);
            }
            /* Idle means nothing was queued anywhere.  Waiting on credits, on
             * a full send queue or on the limiter is work in progress, and
             * counting it as idle would hide exactly the periods in which the
             * achieved rate is the capacity we want to measure. */
            if (!g_rnet.cfg.disable_monitoring && !had_work_queued) {
                atomic_fetch_add_explicit(&g_rnet.tx_idle_ns, slept_ns,
                    memory_order_relaxed);
            }
        }
    }

    return NULL;
}

/* -------------------------------------------------------------------------
 * Completion thread: CQ poll + callback dispatch + credit return
 * ---------------------------------------------------------------------- */

/*
 * Process a WRITE_WITH_IMM receive completion on the acceptor side.
 * This means a remote sender wrote a block into one of our receive slots.
 */
static void handle_recv_imm(struct rnet_conn *conn, struct ibv_wc *wc)
{
    uint32_t imm_data = ntohl(wc->imm_data);
    uint32_t slot_id = rnet_imm_slot(imm_data);
    int ring_idx;
    struct rnet_recv_ring *ring;
    struct rnet_block_meta *meta;
    void *payload;
    uint32_t payload_size;

    if (rnet_imm_epoch(imm_data) != (conn->peer_epoch & RNET_IMM_SLOT_MASK)) {
        fprintf(stderr, "rnet: stale write IMM from %s\n", conn->peer_ip);
        rnet_connection_fail(conn, EPROTO);
        return;
    }

    ring_idx = find_recv_ring_idx(conn->peer_ip);
    if (ring_idx < 0 || ring_idx >= g_rnet.num_recv_rings) {
        fprintf(stderr, "rnet: no recv ring for peer %s\n", conn->peer_ip);
        rnet_connection_fail(conn, EPROTO);
        return;
    }
    ring = g_rnet.recv_rings[ring_idx];
    if (!ring) {
        fprintf(stderr, "rnet: null recv ring for peer %s\n", conn->peer_ip);
        rnet_connection_fail(conn, EPROTO);
        return;
    }

    /* Claim the slot: GRANTED -> WRITTEN */
    if (rnet_recv_ring_claim_slot(ring, slot_id) != 0) {
        fprintf(stderr, "rnet: claim slot %u failed for %s\n",
                slot_id, conn->peer_ip);
        rnet_connection_fail(conn, EPROTO);
        return;
    }

    /* Read block metadata from the slot */
    meta = rnet_recv_ring_slot_ptr(ring, slot_id);
    if (!meta) {
        fprintf(stderr, "rnet: bad slot ptr %u\n", slot_id);
        rnet_connection_fail(conn, EPROTO);
        return;
    }

    /* Validate metadata */
    if (meta->magic != RNET_MAGIC || meta->version != RNET_VERSION ||
        meta->payload_size > ring->slot_size - RNET_META_SIZE) {
        fprintf(stderr, "rnet: invalid metadata in slot %u from %s\n",
                slot_id, conn->peer_ip);
        rnet_connection_fail(conn, EPROTO);
        return;
    }

    payload_size = meta->payload_size;
    payload = (char *)meta + RNET_META_SIZE;

    /* Mark slot as DELIVERING */
    rnet_recv_ring_deliver_slot(ring, slot_id);

    /* Update heartbeat */
    conn->last_heartbeat = time(NULL);

    /* Invoke user receive callback */
    if (g_rnet.recv_cb) {
        g_rnet.recv_cb(meta->mid, meta->rid, meta->bid,
                        payload, payload_size, meta->flags,
                        conn->peer_ip);
    }

    /* Mark slot as CONSUMED */
    rnet_recv_ring_consume_slot(ring, slot_id);

    /* Return credit to sender via RDMA SEND on the same QP */
    if (rnet_post_send_credit(conn, slot_id, conn->local_epoch) != 0) {
        fprintf(stderr, "rnet: post_send_credit failed for %s slot %u\n",
                conn->peer_ip, slot_id);
        rnet_connection_fail(conn, EIO);
        return;
    }

    /* Repost recv WR for future WRITE_WITH_IMM notifications */
    if (rnet_recv_ring_repost_recv(ring, conn->qp, slot_id) != 0) {
        rnet_connection_fail(conn, EIO);
    }
}

/*
 * Process a SEND_WITH_IMM completion containing a credit return
 * on the initiator side.  imm_data = returned slot_id.
 */
static void handle_credit_return(struct rnet_conn *conn, struct ibv_wc *wc)
{
    uint32_t imm_data = ntohl(wc->imm_data);
    uint32_t slot_id = rnet_imm_slot(imm_data);
    struct rnet_send_task *task = NULL;
    struct rnet_send_task *retire_task = NULL;
    rnet_push_cb_t cb = NULL;
    void *cb_ctx = NULL;

    pthread_mutex_lock(&conn->lock);

    if (rnet_imm_epoch(imm_data) != (conn->peer_epoch & RNET_IMM_SLOT_MASK)) {
        fprintf(stderr, "rnet: stale credit IMM from %s\n", conn->peer_ip);
        pthread_mutex_unlock(&conn->lock);
        return;
    }

    if (slot_id >= conn->remote_ring_num_slots) {
        fprintf(stderr, "rnet: invalid returned slot %u from %s\n",
                slot_id, conn->peer_ip);
        pthread_mutex_unlock(&conn->lock);
        rnet_connection_fail(conn, EPROTO);
        return;
    }

    /* Mark the specific slot as available in the bitmap */
    if (conn->remote_slot_bitmap) {
        uint64_t mask = 1ULL << (slot_id % 64);
        conn->remote_slot_bitmap[slot_id / 64] |= mask;
    }
    conn->remote_free_credits++;
    conn->last_heartbeat = time(NULL);  /* activity = connection alive */

    /* Fire push callback for the task that used this slot */
    if (conn->task_by_slot) {
        task = conn->task_by_slot[slot_id];
        conn->task_by_slot[slot_id] = NULL;
    }
    if (!task) {
        fprintf(stderr, "rnet: duplicate credit for slot %u from %s\n",
                slot_id, conn->peer_ip);
        pthread_mutex_unlock(&conn->lock);
        rnet_connection_fail(conn, EPROTO);
        return;
    }
    if (task) {
        if (!task->credit_returned) {
            atomic_fetch_add_explicit(&g_rnet.completed_bytes, task->total_len,
                                      memory_order_relaxed);
            if (!g_rnet.cfg.disable_monitoring)
                atomic_fetch_add_explicit(&g_rnet.completed_payload_bytes,
                    task->monitored_len, memory_order_relaxed);
        }
        task->credit_returned = 1;
        rnet_pending_release(task);
        if (!task->cb_fired) {
            task->cb_fired = 1;
            cb = task->cb;
            cb_ctx = task->cb_ctx;
        }
        if (task->local_complete) {
            conn->inflight[task->seq % g_rnet.cfg.send_queue_depth] = NULL;
            retire_task = task;
        }
    }

    /* Check if any task is waiting on credit */
    if (conn->send_head && conn->remote_free_credits > 0)
        conn->needs_drain = 1;
    pthread_mutex_unlock(&conn->lock);

    if (cb)
        cb(0, cb_ctx);
    if (retire_task)
        free(retire_task);

    /* Wake TX scheduler */
    rnet_sched_wake();

    /* Repost recv WR for next credit message (zero-length, like acceptor) */
    {
        struct ibv_sge     sge;
        struct ibv_recv_wr wr, *bad_wr;

        memset(&sge, 0, sizeof(sge));
        sge.addr   = (uint64_t)(uintptr_t)g_rnet.send_pool.mem;
        sge.length = 0;
        sge.lkey   = g_rnet.send_pool.mr->lkey;

        memset(&wr, 0, sizeof(wr));
        wr.wr_id   = 0;
        wr.sg_list = &sge;
        wr.num_sge = 1;

        if (ibv_post_recv(conn->qp, &wr, &bad_wr) != 0)
            rnet_connection_fail(conn, EIO);
    }
}

/*
 * Process a WRITE_WITH_IMM send completion on the initiator side.
 * This tells us the local RDMA write completed.  We can free the
 * send buffer and fire the user callback.
 *
 * wr_id for WRITE_WITH_IMM is set to the task's seq number.
 */
static void handle_write_completion(struct rnet_conn *conn, struct ibv_wc *wc)
{
    uint32_t seq = (uint32_t)(wc->wr_id & 0xFFFFFFFFu);
    struct rnet_send_task *task;
    struct rnet_send_task *retire_tasks[RNET_SIG_INTERVAL];
    void *send_bufs[RNET_SIG_INTERVAL];
    uint32_t start_seq;
    uint32_t completed = 0;
    size_t retire_count = 0;
    size_t free_count = 0;

    if (wc->status != IBV_WC_SUCCESS) {
        fprintf(stderr, "rnet: write completion error for %s seq %u: %s\n",
                conn->peer_ip, seq, ibv_wc_status_str(wc->status));
        rnet_connection_fail(conn, EIO);
        return;
    }

    pthread_mutex_lock(&conn->lock);
    start_seq = conn->have_local_cqe_seq ? (conn->last_local_cqe_seq + 1) : 0;
    for (uint32_t cur = start_seq; cur <= seq; cur++) {
        task = conn->inflight[cur % g_rnet.cfg.send_queue_depth];
        if (!task || task->seq != cur || task->local_complete)
            continue;

        task->state = TASK_COMPLETED_LOCAL;
        task->local_complete = 1;
        completed++;
        conn->last_heartbeat = time(NULL);  /* activity = connection alive */
        if (task->send_buf && free_count < RNET_SIG_INTERVAL) {
            send_bufs[free_count++] = task->send_buf;
            task->send_buf = NULL;
        }
        if (task->credit_returned && retire_count < RNET_SIG_INTERVAL) {
            conn->inflight[cur % g_rnet.cfg.send_queue_depth] = NULL;
            retire_tasks[retire_count++] = task;
        }
    }
    if (completed > 0 && conn->sq_posted >= completed)
        conn->sq_posted -= completed;
    else if (completed > 0)
        conn->sq_posted = 0;
    conn->last_local_cqe_seq = seq;
    conn->have_local_cqe_seq = 1;
    pthread_mutex_unlock(&conn->lock);

    for (size_t i = 0; i < free_count; i++)
        rnet_send_pool_free(&g_rnet.send_pool, send_bufs[i]);
    for (size_t i = 0; i < retire_count; i++)
        free(retire_tasks[i]);
    if (completed > 0)
        rnet_sched_wake();

    /* Do NOT fire push callback here.  The callback fires when the credit
     * return arrives (via handle_credit_return), confirming the remote
     * side has consumed the block. */
}

/* Main completion processing */
static void process_one_completion(struct ibv_wc *wc)
{
    struct rnet_conn *conn;

    if (wc->status != IBV_WC_SUCCESS) {
        fprintf(stderr, "rnet: CQE error: %s qpn=%u\n",
                ibv_wc_status_str(wc->status), wc->qp_num);
        conn = find_conn_by_qpn(wc->qp_num);
        if (conn) {
            rnet_connection_fail(conn, EIO);
        }
        return;
    }


    conn = find_conn_by_qpn(wc->qp_num);
    if (!conn)
        return;

    switch (wc->opcode) {
    case IBV_WC_RECV_RDMA_WITH_IMM:
        /* WRITE_WITH_IMM arrival on the receive side. */
        if (!conn->is_initiator) {
            handle_recv_imm(conn, wc);
        } else {
            fprintf(stderr, "rnet: unexpected RDMA_WITH_IMM CQE on initiator %s\n",
                    conn->peer_ip);
        }
        break;

    case IBV_WC_RECV:
        if (conn->is_initiator) {
            if (wc->wc_flags & IBV_WC_WITH_IMM) {
                handle_credit_return(conn, wc);
            } else {
                fprintf(stderr, "rnet: credit return without IMM from %s\n",
                        conn->peer_ip);
                rnet_connection_fail(conn, EPROTO);
            }
        }
        break;

    case IBV_WC_RDMA_WRITE:
        /* Initiator side: our WRITE completed locally */
        handle_write_completion(conn, wc);
        break;

    case IBV_WC_SEND:
        /* Acceptor side: our credit SEND completed.
         * Also updates heartbeat — activity means connection is alive. */
        conn->last_heartbeat = time(NULL);
        if (!conn->is_initiator) {
            uint32_t slot_id = (uint32_t)(wc->wr_id & 0xFFFFFFFFu);
            int ring_idx = find_recv_ring_idx(conn->peer_ip);

            if (ring_idx >= 0 && ring_idx < g_rnet.num_recv_rings &&
                g_rnet.recv_rings[ring_idx]) {
                if (rnet_recv_ring_release_slot(g_rnet.recv_rings[ring_idx],
                                                slot_id) != 0) {
                    fprintf(stderr, "rnet: release slot %u failed for %s\n",
                            slot_id, conn->peer_ip);
                    rnet_connection_fail(conn, EIO);
                }
            }
        }
        break;

    default:
        break;
    }
}

/* Completion thread loop */
static void *rnet_completion_loop(void *arg)
{
    struct ibv_wc wc[RNET_POLL_BATCH];
    (void)arg;

    rnet_pin_thread_to_cpu(g_rnet.cfg.rnet_thread_cpu);

    while (g_rnet.running) {
        int n = ibv_poll_cq(g_rnet.cq, RNET_POLL_BATCH, wc);
        if (n < 0) {
            fprintf(stderr, "rnet: ibv_poll_cq error\n");
            break;
        }
        if (n == 0) {
            usleep(100);  /* 100 us backoff when idle */
            continue;
        }

        for (int i = 0; i < n; i++)
            process_one_completion(&wc[i]);
    }

    return NULL;
}

/* -------------------------------------------------------------------------
 * Public API — lifecycle
 * ---------------------------------------------------------------------- */

static void apply_config_defaults(struct rnet_config *cfg)
{
    if (cfg->block_size == 0)
        cfg->block_size = RNET_DEFAULT_BLOCK_SIZE;
    if (cfg->send_pool_blocks == 0)
        cfg->send_pool_blocks = RNET_DEFAULT_SEND_BLOCKS;
    if (cfg->recv_slots_per_peer == 0)
        cfg->recv_slots_per_peer = RNET_DEFAULT_RECV_SLOTS;
    if (cfg->initial_credits == 0)
        cfg->initial_credits = RNET_DEFAULT_INITIAL_CREDITS;
    if (cfg->send_queue_depth == 0)
        cfg->send_queue_depth = RNET_DEFAULT_QUEUE_DEPTH;
    if (cfg->recv_queue_depth == 0)
        cfg->recv_queue_depth = RNET_DEFAULT_QUEUE_DEPTH;
    if (cfg->max_pending_per_peer == 0)
        cfg->max_pending_per_peer = RNET_DEFAULT_QUEUE_DEPTH;
    if (cfg->oob_listen_port == 0)
        cfg->oob_listen_port = RNET_DEFAULT_OOB_PORT;
    if (cfg->rate_limit_bytes_per_sec != 0 &&
        cfg->rate_limit_burst_bytes == 0)
        cfg->rate_limit_burst_bytes = cfg->block_size;
}

static int validate_config(const struct rnet_config *cfg)
{
    if (cfg->block_size < RNET_META_SIZE + 64) {
        fprintf(stderr, "rnet: block_size too small (min %zu)\n",
                RNET_META_SIZE + 64);
        return EINVAL;
    }
    if (cfg->block_size > RNET_MAX_BLOCK_SIZE) {
        fprintf(stderr, "rnet: block_size exceeds max (%u)\n",
                RNET_MAX_BLOCK_SIZE);
        return EINVAL;
    }
    if (cfg->send_pool_blocks < 4)
        return EINVAL;
    if (cfg->recv_slots_per_peer < 4)
        return EINVAL;
    if (cfg->recv_slots_per_peer > RNET_IMM_SLOT_MASK + 1u) {
        fprintf(stderr, "rnet: recv_slots_per_peer exceeds IMM slot range\n");
        return EINVAL;
    }
    if (cfg->initial_credits > cfg->recv_slots_per_peer)
        return EINVAL;
    if (cfg->initial_credits > cfg->send_queue_depth)
        return EINVAL;
    if (cfg->rate_limit_bytes_per_sec != 0 &&
        cfg->rate_limit_burst_bytes < cfg->block_size) {
        fprintf(stderr, "rnet: rate_limit_burst_bytes must fit one block\n");
        return EINVAL;
    }
    return 0;
}

int rnet_init(const struct rnet_config *config)
{
    int ret;

    if (!config)
        return EINVAL;

    if (g_rnet.state != RNET_UNINITIALIZED) {
        fprintf(stderr, "rnet: already initialized\n");
        return EALREADY;
    }

    memset(&g_rnet, 0, sizeof(g_rnet));
    g_rnet.cfg = *config;

    /* Copy strings to stable storage */
    if (config->dev_name && config->dev_name[0]) {
        strncpy(g_rnet.dev_name_buf, config->dev_name,
                sizeof(g_rnet.dev_name_buf) - 1);
        g_rnet.cfg.dev_name = g_rnet.dev_name_buf;
    }
    if (config->local_ip && config->local_ip[0]) {
        strncpy(g_rnet.local_ip_buf, config->local_ip,
                sizeof(g_rnet.local_ip_buf) - 1);
        g_rnet.cfg.local_ip = g_rnet.local_ip_buf;
    }

    apply_config_defaults(&g_rnet.cfg);
    ret = validate_config(&g_rnet.cfg);
    if (ret) {
        fprintf(stderr, "rnet: invalid config: %s\n", strerror(ret));
        return ret;
    }

    pthread_mutex_init(&g_rnet.conn_lock, NULL);
    pthread_mutex_init(&g_rnet.observation_lock, NULL);
    if (g_rnet.cfg.detailed_observation && !g_rnet.cfg.rate_limit_burst_bytes)
        g_rnet.cfg.rate_limit_burst_bytes = g_rnet.cfg.block_size;
    g_rnet.rate_last_ns = rnet_monotonic_ns();
    g_rnet.rate_tokens = (long double)g_rnet.cfg.rate_limit_burst_bytes;
    atomic_init(&g_rnet.requested_rate, g_rnet.cfg.rate_limit_bytes_per_sec);
    g_rnet.observation.timestamp_ns = g_rnet.rate_last_ns;
    g_rnet.observation.applied_rate_ns = g_rnet.rate_last_ns;
    g_rnet.observation.applied_rate_bytes_per_sec = g_rnet.cfg.rate_limit_bytes_per_sec;
    g_rnet.oob_listen_fd = -1;
    g_rnet.epoll_fd = -1;

    srand((unsigned)time(NULL) ^ (unsigned)getpid());

    /* Initialize RDMA (device, PD, CQ, send pool) */
    ret = rnet_rdma_init();
    if (ret) {
        fprintf(stderr, "rnet: RDMA init failed: %s\n", strerror(ret));
        return ret;
    }

    g_rnet.state = RNET_INITIALIZED;

    fprintf(stderr, "rnet: initialized (block_size=%u, send_blocks=%u, "
            "recv_slots=%u, initial_credits=%u)\n",
            g_rnet.cfg.block_size, g_rnet.cfg.send_pool_blocks,
            g_rnet.cfg.recv_slots_per_peer, g_rnet.cfg.initial_credits);
    return 0;
}

int rnet_start(void)
{
    int ret;

    if (g_rnet.state != RNET_INITIALIZED) {
        fprintf(stderr, "rnet: cannot start in state %d\n", g_rnet.state);
        return EINVAL;
    }

    g_rnet.state = RNET_STARTING;
    g_rnet.running = 1;

    /* Pre-allocate receive rings for registered peers.
     * Each ring will be used when the corresponding peer connects to us. */
    for (int i = 0; i < g_rnet.num_peers; i++) {
        struct rnet_recv_ring *ring = calloc(1, sizeof(*ring));
        if (!ring) {
            g_rnet.state = RNET_ERROR;
            return ENOMEM;
        }
        ret = rnet_recv_ring_init(ring, g_rnet.pd,
                                   g_rnet.cfg.block_size,
                                   g_rnet.cfg.recv_slots_per_peer,
                                   g_rnet.cfg.initial_credits);
        if (ret) {
            free(ring);
            g_rnet.state = RNET_ERROR;
            return ret;
        }
        rnet_recv_ring_grant_initial(ring);
        g_rnet.recv_rings[i] = ring;
        g_rnet.num_recv_rings = i + 1;

        fprintf(stderr, "rnet: recv ring[%d] for %s: %u slots x %u bytes\n",
                i, g_rnet.peers[i].ip,
                g_rnet.cfg.recv_slots_per_peer, g_rnet.cfg.block_size);
    }

    /* Bootstrap registered peers while application workers are still idle. */
    for (int i = 0; i < g_rnet.num_peers; i++) {
        if (!rnet_get_or_create_initiator_conn(g_rnet.peers[i].ip)) {
            g_rnet.state = RNET_ERROR;
            return ENOMEM;
        }
    }

    /* Start OOB thread (TCP listen/connect) */
    ret = rnet_oob_init();
    if (ret) {
        fprintf(stderr, "rnet: OOB init failed: %s\n", strerror(ret));
        g_rnet.state = RNET_ERROR;
        return ret;
    }

    /* Start TX scheduler thread */
    ret = pthread_create(&g_rnet.tx_sched_thread, NULL,
                         rnet_tx_sched_loop, NULL);
    if (ret) {
        fprintf(stderr, "rnet: TX sched thread create failed: %s\n",
                strerror(ret));
        g_rnet.running = 0;
        rnet_oob_shutdown();
        g_rnet.state = RNET_ERROR;
        return ret;
    }

    /* Start completion thread */
    ret = pthread_create(&g_rnet.completion_thread, NULL,
                         rnet_completion_loop, NULL);
    if (ret) {
        fprintf(stderr, "rnet: completion thread create failed: %s\n",
                strerror(ret));
        g_rnet.running = 0;
        rnet_sched_wake();
        pthread_join(g_rnet.tx_sched_thread, NULL);
        rnet_oob_shutdown();
        g_rnet.state = RNET_ERROR;
        return ret;
    }

    g_rnet.state = RNET_RUNNING;


    fprintf(stderr, "rnet: RUNNING (OOB on port %u, %d peers)\n",
            g_rnet.cfg.oob_listen_port, g_rnet.num_peers);
    return 0;
}

void rnet_shutdown(void)
{
    if (g_rnet.state < RNET_RUNNING) {
        g_rnet.state = RNET_STOPPED;
        return;
    }

    g_rnet.state = RNET_DRAINING;
    g_rnet.running = 0;

    /* Wake scheduler so it exits */
    rnet_sched_wake();

    /* Join threads */
    if (g_rnet.oob_thread)
        pthread_join(g_rnet.oob_thread, NULL);
    if (g_rnet.tx_sched_thread)
        pthread_join(g_rnet.tx_sched_thread, NULL);
    if (g_rnet.completion_thread)
        pthread_join(g_rnet.completion_thread, NULL);

    /* Destroy all connections */
    pthread_mutex_lock(&g_rnet.conn_lock);
    for (int b = 0; b < RNET_CONN_HASH_SIZE; b++) {
        struct rnet_conn *c = g_rnet.conn_table[b];
        while (c) {
            struct rnet_conn *next = c->hash_next;

            if (c->oob_fd >= 0) {
                close(c->oob_fd);
                c->oob_fd = -1;
            }
            rnet_destroy_qp(c);

            /* API callers are stopped; uncommitted handles have no callback. */
            struct rnet_send_task *reserved = c->reserved_head;
            while (reserved) {
                struct rnet_send_task *rn = reserved->reserved_next;
                rnet_send_pool_free(&g_rnet.send_pool, reserved->send_buf);
                free(reserved);
                reserved = rn;
            }
            c->reserved_head = NULL;
            c->reserved_depth = 0;

            /* Free pending send tasks */
            struct rnet_send_task *t = c->send_head;
            while (t) {
                struct rnet_send_task *tn = t->next;
                rnet_pending_release(t);
                if (t->send_buf)
                    rnet_send_pool_free(&g_rnet.send_pool, t->send_buf);
                if (t->cb)
                    t->cb(ESHUTDOWN, t->cb_ctx);
                free(t);
                t = tn;
            }
            for (uint32_t i = 0; i < g_rnet.cfg.send_queue_depth; i++) {
                struct rnet_send_task *it = c->inflight[i];

                if (!it)
                    continue;
                c->inflight[i] = NULL;
                rnet_pending_release(it);
                if (it->send_buf)
                    rnet_send_pool_free(&g_rnet.send_pool, it->send_buf);
                if (!it->cb_fired && it->cb)
                    it->cb(ESHUTDOWN, it->cb_ctx);
                free(it);
            }
            free(c->remote_slot_bitmap);
            c->remote_slot_bitmap = NULL;
            free(c->task_by_slot);
            c->task_by_slot = NULL;
            pthread_mutex_destroy(&c->lock);
            free(c);
            c = next;
        }
        g_rnet.conn_table[b] = NULL;
    }
    pthread_mutex_unlock(&g_rnet.conn_lock);

    rnet_oob_shutdown();
    rnet_rdma_shutdown();

    pthread_mutex_destroy(&g_rnet.conn_lock);
    pthread_mutex_destroy(&g_rnet.observation_lock);

    g_rnet.state = RNET_STOPPED;
    fprintf(stderr, "rnet: STOPPED\n");
}

/* -------------------------------------------------------------------------
 * Public API — peer registration & handler
 * ---------------------------------------------------------------------- */

int rnet_register_peer(const char *peer_ip, uint16_t peer_oob_port)
{
    struct in_addr addr;

    if (!peer_ip || peer_oob_port == 0 ||
        inet_pton(AF_INET, peer_ip, &addr) != 1)
        return EINVAL;

    if (g_rnet.state != RNET_INITIALIZED) {
        fprintf(stderr, "rnet: must register peers before rnet_start()\n");
        return EINVAL;
    }

    pthread_mutex_lock(&g_rnet.conn_lock);

    /* Check duplicate */
    for (int i = 0; i < g_rnet.num_peers; i++) {
        if (strcmp(g_rnet.peers[i].ip, peer_ip) == 0) {
            g_rnet.peers[i].oob_port = peer_oob_port;
            pthread_mutex_unlock(&g_rnet.conn_lock);
            return 0;
        }
    }

    if (g_rnet.num_peers >= RNET_MAX_PEERS) {
        pthread_mutex_unlock(&g_rnet.conn_lock);
        return ENOSPC;
    }

    strncpy(g_rnet.peers[g_rnet.num_peers].ip, peer_ip,
            sizeof(g_rnet.peers[0].ip) - 1);
    g_rnet.peers[g_rnet.num_peers].oob_port = peer_oob_port;
    g_rnet.num_peers++;
    pthread_mutex_unlock(&g_rnet.conn_lock);
    return 0;
}

void rnet_set_recv_callback(rnet_recv_cb_t cb)
{
    g_rnet.recv_cb = cb;
}

uint64_t rnet_get_sent_bytes(void)
{
    return atomic_load_explicit(&g_rnet.sent_bytes, memory_order_relaxed);
}

uint64_t rnet_get_sent_payload_bytes(void)
{
    return atomic_load_explicit(&g_rnet.sent_payload_bytes, memory_order_relaxed);
}

uint64_t rnet_get_completed_payload_bytes(void)
{
    return atomic_load_explicit(&g_rnet.completed_payload_bytes, memory_order_relaxed);
}

uint64_t rnet_get_pending_payload_bytes(void)
{
    return atomic_load_explicit(&g_rnet.pending_payload_bytes, memory_order_relaxed);
}

uint64_t rnet_get_completed_bytes(void)
{
    return atomic_load_explicit(&g_rnet.completed_bytes, memory_order_relaxed);
}

uint64_t rnet_get_tx_idle_ns(void)
{
    return atomic_load_explicit(&g_rnet.tx_idle_ns, memory_order_relaxed);
}

uint64_t rnet_get_pending_bytes(void)
{
    return atomic_load_explicit(&g_rnet.pending_bytes, memory_order_relaxed);
}

uint64_t rnet_get_rate_limit_wait_ns(void)
{
    return atomic_load_explicit(&g_rnet.rate_limit_wait_ns,
                                memory_order_relaxed);
}

uint64_t rnet_get_sent_bytes_to_peer(const char *peer_ip)
{
    struct rnet_conn *conn;

    if (!peer_ip)
        return 0;
    conn = find_initiator_conn(peer_ip);
    return conn ? atomic_load_explicit(&conn->sent_bytes, memory_order_relaxed) : 0;
}

double rnet_get_send_pool_occupancy(void)
{
    uint32_t blocks = g_rnet.send_pool.num_blocks;
    uint32_t allocated;

    if (blocks == 0)
        return 0.0;
    allocated = atomic_load_explicit(&g_rnet.send_pool.allocated_blocks,
                                     memory_order_relaxed);
    return (double)allocated / (double)blocks;
}

/* -------------------------------------------------------------------------
 * Public API — push
 * ---------------------------------------------------------------------- */

/* Caller holds conn->lock. A reserved slot becomes queued or is cancelled. */
static void rnet_unlink_reservation(struct rnet_send_task *task)
{
    struct rnet_conn *conn = task->reserved_conn;
    if (task->reserved_prev)
        task->reserved_prev->reserved_next = task->reserved_next;
    else
        conn->reserved_head = task->reserved_next;
    if (task->reserved_next)
        task->reserved_next->reserved_prev = task->reserved_prev;
    conn->reserved_depth--;
    task->reserved_conn = NULL;
    task->reserved_prev = task->reserved_next = NULL;
}

int rnet_send_reserve(const char *dst_ip, size_t max_payload_len,
                      rnet_send_reservation_t **out)
{
    struct rnet_conn *conn;
    struct rnet_send_task *task;
    void *send_buf;

    if (!out)
        return EINVAL;
    *out = NULL;
    if (!dst_ip || g_rnet.state != RNET_RUNNING)
        return EINVAL;
    if (max_payload_len > rnet_max_payload(g_rnet.cfg.block_size))
        return EMSGSIZE;
    conn = rnet_get_or_create_initiator_conn(dst_ip);
    if (!conn)
        return ENOMEM;

    /* Allocate outside the connection lock, before any payload copy. */
    send_buf = rnet_send_pool_alloc(&g_rnet.send_pool);
    if (!send_buf)
        return ENOMEM;
    task = calloc(1, sizeof(*task));
    if (!task) {
        rnet_send_pool_free(&g_rnet.send_pool, send_buf);
        return ENOMEM;
    }
    task->send_buf = send_buf;
    task->total_len = rnet_total_block_size((uint32_t)max_payload_len);
    pthread_mutex_lock(&conn->lock);
    if (conn->send_depth + conn->reserved_depth >=
        (int)g_rnet.cfg.max_pending_per_peer) {
        pthread_mutex_unlock(&conn->lock);
        rnet_send_pool_free(&g_rnet.send_pool, send_buf);
        free(task);
        return ENOSPC;
    }
    task->reserved_conn = conn;
    task->reserved_next = conn->reserved_head;
    if (conn->reserved_head)
        conn->reserved_head->reserved_prev = task;
    conn->reserved_head = task;
    conn->reserved_depth++;
    pthread_mutex_unlock(&conn->lock);
    *out = task;
    return 0;
}

void rnet_send_cancel(rnet_send_reservation_t *task)
{
    struct rnet_conn *conn;
    if (!task)
        return;
    conn = task->reserved_conn;
    pthread_mutex_lock(&conn->lock);
    rnet_unlink_reservation(task);
    pthread_mutex_unlock(&conn->lock);
    rnet_send_pool_free(&g_rnet.send_pool, task->send_buf);
    free(task);
}

int rnet_send_commit(rnet_send_reservation_t *task,
                     int mid, int rid, int bid, const void *payload,
                     size_t payload_len, uint32_t flags,
                     rnet_push_cb_t cb, void *ctx)
{
    struct rnet_conn *conn;
    struct rnet_block_meta *meta;
    uint32_t total_len;
    if (!task || !cb)
        return EINVAL;
    if (g_rnet.state != RNET_RUNNING)
        return ESHUTDOWN;
    if (payload_len > task->total_len - RNET_META_SIZE)
        return EMSGSIZE;
    conn = task->reserved_conn;
    total_len = rnet_total_block_size((uint32_t)payload_len);
    meta = task->send_buf;
    memset(meta, 0, sizeof(*meta));
    meta->magic = RNET_MAGIC;
    meta->version = RNET_VERSION;
    meta->mid = mid;
    meta->rid = rid;
    meta->bid = bid;
    meta->payload_size = (uint32_t)payload_len;
    meta->flags = flags;
    if (payload && payload_len > 0)
        memcpy((char *)task->send_buf + RNET_META_SIZE, payload, payload_len);

    task->mid = mid;
    task->rid = rid;
    task->bid = bid;
    task->flags = flags;
    task->total_len = total_len;
    task->monitored_len = payload_len > g_rnet.cfg.monitor_payload_prefix_bytes
        ? (uint32_t)payload_len - g_rnet.cfg.monitor_payload_prefix_bytes : 0;
    task->state = TASK_QUEUED;
    task->cb = cb;
    task->cb_ctx = ctx;
    task->pending_accounted = 1;

    pthread_mutex_lock(&conn->lock);
    /* The slot is already ours. No allocation or capacity check after DMA. */
    rnet_unlink_reservation(task);
    if (g_rnet.cfg.detailed_observation) {
        pthread_mutex_lock(&g_rnet.observation_lock);
        rnet_observation_advance(rnet_monotonic_ns());
        ++g_rnet.observation.pending_blocks;
        ++g_rnet.observation.queued_blocks;
        g_rnet.observation.pending_payload_bytes += task->monitored_len;
        pthread_mutex_unlock(&g_rnet.observation_lock);
    }
    atomic_fetch_add_explicit(&g_rnet.pending_bytes, total_len,
                              memory_order_relaxed);
    if (!g_rnet.cfg.disable_monitoring)
        atomic_fetch_add_explicit(&g_rnet.pending_payload_bytes,
                                  task->monitored_len, memory_order_relaxed);
    if (!conn->send_head)
        conn->send_head = task;
    else
        conn->send_tail->next = task;
    conn->send_tail = task;
    conn->send_depth++;
    conn->needs_drain = 1;
    pthread_mutex_unlock(&conn->lock);
    rnet_sched_wake();
    return 0;
}

int rnet_push(const char *dst_ip,
              int mid, int rid, int bid,
              const void *payload, size_t payload_len,
              uint32_t flags,
              rnet_push_cb_t cb, void *ctx)
{
    rnet_send_reservation_t *reservation;
    int ret;
    if (!cb)
        return EINVAL;
    ret = rnet_send_reserve(dst_ip, payload_len, &reservation);
    if (ret)
        return ret;
    ret = rnet_send_commit(reservation, mid, rid, bid, payload, payload_len,
                           flags, cb, ctx);
    if (ret)
        rnet_send_cancel(reservation);
    return ret;
}

int rnet_set_rate_limit(uint64_t bytes_per_sec)
{
    if (!g_rnet.cfg.detailed_observation || g_rnet.state != RNET_RUNNING)
        return EINVAL;
    atomic_store_explicit(&g_rnet.requested_rate, bytes_per_sec, memory_order_release);
    rnet_sched_wake();
    return 0;
}

int rnet_observation_snapshot(struct rnet_observation *out)
{
    if (!out || !g_rnet.cfg.detailed_observation) return EINVAL;
    pthread_mutex_lock(&g_rnet.observation_lock);
    rnet_observation_advance(rnet_monotonic_ns());
    *out = g_rnet.observation;
    pthread_mutex_unlock(&g_rnet.observation_lock);
    return 0;
}

uint32_t rnet_transfer_overhead_bytes(void)
{
    return (uint32_t)RNET_META_SIZE;
}
