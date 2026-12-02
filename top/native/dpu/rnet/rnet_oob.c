/*
 * rnet_oob.c — non-blocking TCP control plane for RNET.
 *
 * The OOB thread owns TCP progress.  In particular, scheduler and accept
 * paths never wait for connect(), send(), or recv(); a missing peer cannot
 * stall the data scheduler.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <time.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/epoll.h>

#include <rnet/rnet_internal.h>

#define MAX_EPOLL_EVENTS 64
#define EPOLL_TIMEOUT_MS 1000

static uint64_t monotonic_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static int set_nonblocking(int fd)
{
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0)
        return errno;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0 ? errno : 0;
}

static int peer_ring_index(const char *peer_ip)
{
    for (int i = 0; i < g_rnet.num_peers; i++)
        if (strcmp(g_rnet.peers[i].ip, peer_ip) == 0)
            return i;
    return -1;
}

static struct rnet_conn *oob_find_acceptor(const char *peer_ip)
{
    struct rnet_conn *conn;
    uint32_t h = rnet_hash_ip(peer_ip);

    pthread_mutex_lock(&g_rnet.conn_lock);
    for (conn = g_rnet.conn_table[h]; conn; conn = conn->hash_next)
        if (!conn->is_initiator && strcmp(conn->peer_ip, peer_ip) == 0)
            break;
    pthread_mutex_unlock(&g_rnet.conn_lock);
    return conn;
}

static void insert_conn(struct rnet_conn *conn)
{
    uint32_t h = rnet_hash_ip(conn->peer_ip);
    pthread_mutex_lock(&g_rnet.conn_lock);
    conn->hash_next = g_rnet.conn_table[h];
    g_rnet.conn_table[h] = conn;
    pthread_mutex_unlock(&g_rnet.conn_lock);
}

static uint32_t oob_events_for(const struct rnet_conn *conn)
{
    uint32_t events = EPOLLERR | EPOLLHUP | EPOLLRDHUP;
    if (conn->oob_phase == OOB_PHASE_CONNECTING ||
        conn->oob_phase == OOB_PHASE_INIT_SEND_HANDSHAKE ||
        conn->oob_phase == OOB_PHASE_ACCEPT_SEND_HANDSHAKE)
        events |= EPOLLOUT;
    if (conn->oob_phase == OOB_PHASE_INIT_RECV_HANDSHAKE ||
        conn->oob_phase == OOB_PHASE_ACCEPT_RECV_HANDSHAKE ||
        conn->oob_phase == OOB_PHASE_CONNECTED)
        events |= EPOLLIN;
    return events;
}

static int oob_update_fd(struct rnet_conn *conn)
{
    struct epoll_event ev;
    int op;

    if (conn->oob_fd < 0)
        return EINVAL;
    memset(&ev, 0, sizeof(ev));
    ev.events = oob_events_for(conn);
    ev.data.ptr = conn;
    op = conn->oob_registered ? EPOLL_CTL_MOD : EPOLL_CTL_ADD;
    if (epoll_ctl(g_rnet.epoll_fd, op, conn->oob_fd, &ev) < 0)
        return errno;
    conn->oob_registered = 1;
    return 0;
}

static void oob_close_fd(struct rnet_conn *conn)
{
    if (conn->oob_registered && conn->oob_fd >= 0)
        epoll_ctl(g_rnet.epoll_fd, EPOLL_CTL_DEL, conn->oob_fd, NULL);
    conn->oob_registered = 0;
    if (conn->oob_fd >= 0)
        close(conn->oob_fd);
    conn->oob_fd = -1;
    conn->oob_phase = OOB_PHASE_NONE;
    conn->oob_tx_off = 0;
    conn->oob_rx_off = 0;
}

static void build_handshake(struct rnet_conn *conn,
                            const struct rnet_recv_ring *ring,
                            struct rnet_oob_handshake *hs)
{
    memset(hs, 0, sizeof(*hs));
    hs->magic = RNET_MAGIC;
    hs->version = RNET_VERSION;
    hs->node_id = g_rnet.cfg.node_id;
    hs->qpn = conn->local_qpn;
    hs->psn = conn->local_psn;
    hs->lid = g_rnet.local_lid;
    hs->conn_epoch = conn->local_epoch;
    if (g_rnet.gid_index >= 0) {
        memcpy(hs->gid, g_rnet.local_gid.raw, sizeof(hs->gid));
        hs->gid_valid = 1;
    }
    if (g_rnet.cfg.local_ip)
        strncpy(hs->local_ip, g_rnet.cfg.local_ip, sizeof(hs->local_ip) - 1);
    if (ring) {
        hs->ring_base_addr = (uint64_t)(uintptr_t)ring->mem;
        hs->ring_rkey = ring->mr->rkey;
        hs->ring_slot_size = ring->slot_size;
        hs->ring_num_slots = ring->num_slots;
        hs->initial_credits = ring->initial_credits;
    }
}

static int apply_handshake(struct rnet_conn *conn,
                           const struct rnet_oob_handshake *hs,
                           int require_ring)
{
    uint32_t nslots;

    if (hs->magic != RNET_MAGIC || hs->version != RNET_VERSION ||
        hs->qpn == 0 || hs->conn_epoch == 0 ||
        !memchr(hs->local_ip, '\0', sizeof(hs->local_ip)) ||
        strcmp(hs->local_ip, conn->peer_ip) != 0)
        return EPROTO;
    if (require_ring &&
        (hs->ring_base_addr == 0 || hs->ring_rkey == 0 ||
         hs->ring_slot_size < RNET_META_SIZE || hs->ring_num_slots < 4 ||
         hs->ring_num_slots > RNET_IMM_SLOT_MASK + 1u ||
         hs->initial_credits == 0 || hs->initial_credits > hs->ring_num_slots))
        return EPROTO;

    conn->remote_qpn = hs->qpn;
    conn->remote_psn = hs->psn;
    conn->remote_lid = hs->lid;
    conn->peer_epoch = hs->conn_epoch;
    conn->use_gid = hs->gid_valid ? 1 : 0;
    if (hs->gid_valid)
        memcpy(conn->remote_gid.raw, hs->gid, sizeof(hs->gid));

    if (!require_ring)
        return 0;

    conn->remote_ring_base = hs->ring_base_addr;
    conn->remote_ring_rkey = hs->ring_rkey;
    conn->remote_ring_slot_size = hs->ring_slot_size;
    conn->remote_ring_num_slots = hs->ring_num_slots;
    conn->remote_free_credits = hs->initial_credits;
    conn->remote_next_slot = 0;
    nslots = hs->ring_num_slots;
    free(conn->remote_slot_bitmap);
    free(conn->task_by_slot);
    conn->remote_slot_bitmap = calloc((nslots + 63) / 64,
                                      sizeof(*conn->remote_slot_bitmap));
    conn->task_by_slot = calloc(nslots, sizeof(*conn->task_by_slot));
    if (!conn->remote_slot_bitmap || !conn->task_by_slot)
        return ENOMEM;
    for (uint32_t i = 0; i < hs->initial_credits; i++)
        conn->remote_slot_bitmap[i / 64] |= 1ULL << (i % 64);
    return 0;
}

static int finish_initiator_connection(struct rnet_conn *conn)
{
    int ret = rnet_connect_qp(conn);
    if (ret)
        return ret;
    for (uint32_t i = 0; i < g_rnet.cfg.recv_queue_depth; i++) {
        struct ibv_sge sge;
        struct ibv_recv_wr wr, *bad_wr;
        memset(&sge, 0, sizeof(sge));
        sge.addr = (uint64_t)(uintptr_t)g_rnet.send_pool.mem;
        sge.lkey = g_rnet.send_pool.mr->lkey;
        memset(&wr, 0, sizeof(wr));
        wr.wr_id = i;
        wr.sg_list = &sge;
        wr.num_sge = 1;
        if (ibv_post_recv(conn->qp, &wr, &bad_wr))
            return EIO;
    }
    pthread_mutex_lock(&conn->lock);
    conn->state = CONN_CONNECTED;
    conn->last_heartbeat = time(NULL);
    conn->retry_backoff_sec = 1;
    conn->needs_drain = conn->send_head != NULL;
    pthread_mutex_unlock(&conn->lock);
    rnet_sched_wake();
    return 0;
}

static int finish_acceptor_connection(struct rnet_conn *conn, int ring_idx)
{
    struct rnet_recv_ring *ring = g_rnet.recv_rings[ring_idx];
    int ret;
    if (!ring)
        return EINVAL;
    ret = rnet_connect_qp(conn);
    if (ret)
        return ret;
    ret = rnet_recv_ring_post_recvs(ring, conn->qp, g_rnet.cfg.recv_queue_depth);
    if (ret <= 0)
        return EIO;
    pthread_mutex_lock(&conn->lock);
    conn->state = CONN_CONNECTED;
    conn->last_heartbeat = time(NULL);
    pthread_mutex_unlock(&conn->lock);
    return 0;
}

static int progress_write_handshake(struct rnet_conn *conn)
{
    ssize_t n;
    while (conn->oob_tx_off < conn->oob_tx_len) {
        n = send(conn->oob_fd, (const char *)&conn->oob_tx_handshake +
                 conn->oob_tx_off, conn->oob_tx_len - conn->oob_tx_off,
                 MSG_NOSIGNAL);
        if (n > 0) {
            conn->oob_tx_off += (size_t)n;
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
            return EINPROGRESS;
        return n == 0 ? ECONNRESET : errno;
    }
    return 0;
}

static int progress_read_handshake(struct rnet_conn *conn)
{
    ssize_t n;
    while (conn->oob_rx_off < sizeof(conn->oob_rx_handshake)) {
        n = recv(conn->oob_fd, (char *)&conn->oob_rx_handshake +
                 conn->oob_rx_off, sizeof(conn->oob_rx_handshake) -
                 conn->oob_rx_off, 0);
        if (n > 0) {
            conn->oob_rx_off += (size_t)n;
            continue;
        }
        if (n == 0)
            return ECONNRESET;
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return EINPROGRESS;
        return errno;
    }
    return 0;
}

static void fail_oob_connection(struct rnet_conn *conn, int status)
{
    oob_close_fd(conn);
    rnet_connection_fail(conn, status);
}

static void complete_send_phase(struct rnet_conn *conn)
{
    if (conn->oob_phase == OOB_PHASE_INIT_SEND_HANDSHAKE) {
        conn->oob_phase = OOB_PHASE_INIT_RECV_HANDSHAKE;
        conn->oob_rx_off = 0;
        (void)oob_update_fd(conn);
        return;
    }
    if (conn->oob_phase != OOB_PHASE_ACCEPT_SEND_HANDSHAKE) {
        fail_oob_connection(conn, EPROTO);
        return;
    }
    conn->oob_phase = OOB_PHASE_CONNECTED;
    conn->oob_deadline_ns = 0;
    (void)oob_update_fd(conn);
    fprintf(stderr, "rnet: accepted directed QP from %s\n", conn->peer_ip);
}

static void complete_recv_phase(struct rnet_conn *conn)
{
    int ret;
    if (conn->oob_phase == OOB_PHASE_INIT_RECV_HANDSHAKE) {
        ret = apply_handshake(conn, &conn->oob_rx_handshake, 1);
        if (!ret)
            ret = finish_initiator_connection(conn);
        if (ret) {
            fail_oob_connection(conn, ret);
            return;
        }
        conn->oob_phase = OOB_PHASE_CONNECTED;
        conn->oob_deadline_ns = 0;
        (void)oob_update_fd(conn);
        fprintf(stderr, "rnet: connected to %s (remote slots=%u credits=%u)\n",
                conn->peer_ip, conn->remote_ring_num_slots,
                conn->remote_free_credits);
        return;
    }
    if (conn->oob_phase != OOB_PHASE_ACCEPT_RECV_HANDSHAKE) {
        fail_oob_connection(conn, EPROTO);
        return;
    }
    ret = apply_handshake(conn, &conn->oob_rx_handshake, 0);
    /* The initiator may write as soon as it receives our handshake. */
    if (!ret)
        ret = finish_acceptor_connection(conn, peer_ring_index(conn->peer_ip));
    if (ret) {
        fail_oob_connection(conn, ret);
        return;
    }
    build_handshake(conn, g_rnet.recv_rings[peer_ring_index(conn->peer_ip)],
                    &conn->oob_tx_handshake);
    conn->oob_tx_len = sizeof(conn->oob_tx_handshake);
    conn->oob_tx_off = 0;
    conn->oob_phase = OOB_PHASE_ACCEPT_SEND_HANDSHAKE;
    (void)oob_update_fd(conn);
}

static void accept_new_connection(int listen_fd)
{
    struct sockaddr_in addr;
    socklen_t addr_len = sizeof(addr);
    char peer_ip[16];
    struct rnet_conn *conn;
    struct rnet_recv_ring *ring;
    int fd, ring_idx, one = 1;

    fd = accept(listen_fd, (struct sockaddr *)&addr, &addr_len);
    if (fd < 0) {
        if (errno != EAGAIN && errno != EWOULDBLOCK)
            perror("rnet: accept");
        return;
    }
    if (set_nonblocking(fd)) {
        close(fd);
        return;
    }
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    inet_ntop(AF_INET, &addr.sin_addr, peer_ip, sizeof(peer_ip));
    ring_idx = peer_ring_index(peer_ip);
    if (ring_idx < 0) {
        fprintf(stderr, "rnet: rejecting OOB connection from unregistered %s\n", peer_ip);
        close(fd);
        return;
    }
    ring = g_rnet.recv_rings[ring_idx];
    if (!ring) {
        ring = calloc(1, sizeof(*ring));
        if (!ring || rnet_recv_ring_init(ring, g_rnet.pd, g_rnet.cfg.block_size,
                                         g_rnet.cfg.recv_slots_per_peer,
                                         g_rnet.cfg.initial_credits)) {
            free(ring);
            close(fd);
            return;
        }
        g_rnet.recv_rings[ring_idx] = ring;
        if (ring_idx >= g_rnet.num_recv_rings)
            g_rnet.num_recv_rings = ring_idx + 1;
    }
    if (rnet_recv_ring_reset(ring)) {
        close(fd);
        return;
    }
    conn = oob_find_acceptor(peer_ip);
    if (!conn) {
        conn = calloc(1, sizeof(*conn) + g_rnet.cfg.send_queue_depth *
                      sizeof(*conn->inflight));
        if (!conn) {
            close(fd);
            return;
        }
        snprintf(conn->peer_ip, sizeof(conn->peer_ip), "%s", peer_ip);
        pthread_mutex_init(&conn->lock, NULL);
        conn->is_initiator = 0;
        conn->local_epoch = 1;
        insert_conn(conn);
    } else {
        oob_close_fd(conn);
        rnet_destroy_qp(conn);
        if (++conn->local_epoch == 0)
            conn->local_epoch = 1;
    }
    conn->oob_fd = fd;
    conn->state = CONN_ACCEPTING;
    conn->peer_epoch = 0;
    if (rnet_create_qp(conn)) {
        fail_oob_connection(conn, EIO);
        return;
    }
    conn->oob_phase = OOB_PHASE_ACCEPT_RECV_HANDSHAKE;
    conn->oob_deadline_ns = monotonic_ns() +
        (uint64_t)RNET_OOB_HANDSHAKE_TIMEOUT_SEC * 1000000000ULL;
    conn->oob_rx_off = 0;
    if (oob_update_fd(conn))
        fail_oob_connection(conn, EIO);
}

int rnet_oob_connect(struct rnet_conn *conn)
{
    struct sockaddr_in addr;
    int fd, one = 1;

    fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0)
        return errno;
    if (set_nonblocking(fd)) {
        close(fd);
        return errno;
    }
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    if (g_rnet.cfg.local_ip && g_rnet.cfg.local_ip[0]) {
        struct sockaddr_in local_addr;
        memset(&local_addr, 0, sizeof(local_addr));
        local_addr.sin_family = AF_INET;
        if (inet_pton(AF_INET, g_rnet.cfg.local_ip, &local_addr.sin_addr) != 1 ||
            bind(fd, (struct sockaddr *)&local_addr, sizeof(local_addr)) < 0) {
            int ret = errno ? errno : EINVAL;
            close(fd);
            return ret;
        }
    }
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(conn->peer_oob_port);
    if (inet_pton(AF_INET, conn->peer_ip, &addr.sin_addr) != 1) {
        close(fd);
        return EINVAL;
    }
    conn->oob_fd = fd;
    conn->oob_phase = OOB_PHASE_CONNECTING;
    conn->oob_deadline_ns = monotonic_ns() +
        (uint64_t)RNET_OOB_HANDSHAKE_TIMEOUT_SEC * 1000000000ULL;
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) == 0) {
        build_handshake(conn, NULL, &conn->oob_tx_handshake);
        conn->oob_tx_len = sizeof(conn->oob_tx_handshake);
        conn->oob_tx_off = 0;
        conn->oob_phase = OOB_PHASE_INIT_SEND_HANDSHAKE;
    } else if (errno != EINPROGRESS) {
        int ret = errno;
        oob_close_fd(conn);
        return ret;
    }
    if (oob_update_fd(conn)) {
        int ret = errno;
        oob_close_fd(conn);
        return ret ? ret : EIO;
    }
    return EINPROGRESS;
}

void rnet_oob_send_heartbeat(struct rnet_conn *conn)
{
    (void)conn;
}

static void handle_oob_event(struct rnet_conn *conn, uint32_t events)
{
    int ret;
    if (!conn)
        return;
    if (events & (EPOLLERR | EPOLLHUP | EPOLLRDHUP)) {
        fail_oob_connection(conn, ECONNRESET);
        return;
    }
    if (conn->oob_phase == OOB_PHASE_CONNECTING && (events & EPOLLOUT)) {
        int so_error = 0;
        socklen_t len = sizeof(so_error);
        if (getsockopt(conn->oob_fd, SOL_SOCKET, SO_ERROR, &so_error, &len) ||
            so_error) {
            fail_oob_connection(conn, so_error ? so_error : EIO);
            return;
        }
        build_handshake(conn, NULL, &conn->oob_tx_handshake);
        conn->oob_tx_len = sizeof(conn->oob_tx_handshake);
        conn->oob_tx_off = 0;
        conn->oob_phase = OOB_PHASE_INIT_SEND_HANDSHAKE;
        (void)oob_update_fd(conn);
    }
    if ((conn->oob_phase == OOB_PHASE_INIT_SEND_HANDSHAKE ||
         conn->oob_phase == OOB_PHASE_ACCEPT_SEND_HANDSHAKE) &&
        (events & EPOLLOUT)) {
        ret = progress_write_handshake(conn);
        if (ret && ret != EINPROGRESS) {
            fail_oob_connection(conn, ret);
            return;
        }
        if (!ret)
            complete_send_phase(conn);
    }
    if ((conn->oob_phase == OOB_PHASE_INIT_RECV_HANDSHAKE ||
         conn->oob_phase == OOB_PHASE_ACCEPT_RECV_HANDSHAKE) &&
        (events & EPOLLIN)) {
        ret = progress_read_handshake(conn);
        if (ret && ret != EINPROGRESS) {
            fail_oob_connection(conn, ret);
            return;
        }
        if (!ret)
            complete_recv_phase(conn);
        return;
    }
    if (conn->oob_phase == OOB_PHASE_CONNECTED && (events & EPOLLIN)) {
        char discard[64];
        ssize_t n = recv(conn->oob_fd, discard, sizeof(discard), MSG_DONTWAIT);
        if (n == 0 || n > 0)
            fail_oob_connection(conn, n == 0 ? ECONNRESET : EPROTO);
    }
}

static void check_oob_timeouts(void)
{
    uint64_t now = monotonic_ns();
    for (int b = 0; b < RNET_CONN_HASH_SIZE; b++) {
        struct rnet_conn *conn;
        pthread_mutex_lock(&g_rnet.conn_lock);
        conn = g_rnet.conn_table[b];
        pthread_mutex_unlock(&g_rnet.conn_lock);
        for (; conn; conn = conn->hash_next) {
            if (conn->oob_deadline_ns && now > conn->oob_deadline_ns) {
                fprintf(stderr, "rnet: OOB handshake timed out for %s\n", conn->peer_ip);
                fail_oob_connection(conn, ETIMEDOUT);
            }
        }
    }
}

static void *rnet_oob_loop(void *arg)
{
    struct epoll_event events[MAX_EPOLL_EVENTS];
    (void)arg;
    rnet_pin_thread_to_cpu(g_rnet.cfg.rnet_thread_cpu);
    while (g_rnet.running) {
        int n = epoll_wait(g_rnet.epoll_fd, events, MAX_EPOLL_EVENTS,
                           EPOLL_TIMEOUT_MS);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        for (int i = 0; i < n; i++) {
            if (events[i].data.ptr)
                handle_oob_event(events[i].data.ptr, events[i].events);
            else if (events[i].events & EPOLLIN)
                accept_new_connection(g_rnet.oob_listen_fd);
        }
        check_oob_timeouts();
    }
    return NULL;
}

int rnet_oob_init(void)
{
    struct sockaddr_in addr;
    struct epoll_event ev;
    int fd, one = 1;
    g_rnet.epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (g_rnet.epoll_fd < 0)
        return errno;
    fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0)
        goto fail_epoll;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    if (set_nonblocking(fd))
        goto fail_fd;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(g_rnet.cfg.oob_listen_port);
    if (g_rnet.cfg.local_ip && g_rnet.cfg.local_ip[0]) {
        if (inet_pton(AF_INET, g_rnet.cfg.local_ip, &addr.sin_addr) != 1) {
            errno = EINVAL;
            goto fail_fd;
        }
    } else {
        addr.sin_addr.s_addr = INADDR_ANY;
    }
    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0 || listen(fd, 32) < 0)
        goto fail_fd;
    g_rnet.oob_listen_fd = fd;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN;
    if (epoll_ctl(g_rnet.epoll_fd, EPOLL_CTL_ADD, fd, &ev) < 0)
        goto fail_fd;
    if (pthread_create(&g_rnet.oob_thread, NULL, rnet_oob_loop, NULL) != 0)
        goto fail_fd;
    return 0;
fail_fd:
    { int ret = errno ? errno : EIO; close(fd); g_rnet.oob_listen_fd = -1;
      close(g_rnet.epoll_fd); g_rnet.epoll_fd = -1; return ret; }
fail_epoll:
    return errno;
}

void rnet_oob_shutdown(void)
{
    if (g_rnet.oob_listen_fd >= 0) {
        close(g_rnet.oob_listen_fd);
        g_rnet.oob_listen_fd = -1;
    }
    if (g_rnet.epoll_fd >= 0) {
        close(g_rnet.epoll_fd);
        g_rnet.epoll_fd = -1;
    }
}
