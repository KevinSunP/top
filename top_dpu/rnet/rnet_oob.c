/*
 * rnet_oob.c — Out-of-Band TCP control plane for RNET
 *
 * Manages TCP connections for RDMA session establishment:
 *   - Handshake exchange (QP params, ring advertisement, initial credits)
 *   - Directed QP setup (src initiates, dst accepts)
 *   - Heartbeat monitoring
 *   - Epoll-based event loop in a background thread
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <time.h>
#include <fcntl.h>
#include <pthread.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/epoll.h>

#include "rnet_internal.h"

#define MAX_EPOLL_EVENTS 64
#define EPOLL_TIMEOUT_MS (RNET_HB_INTERVAL_SEC * 1000)

/* -------------------------------------------------------------------------
 * Helpers
 * ---------------------------------------------------------------------- */

static int set_nonblocking(int fd)
{
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0)
        return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

/* Find acceptor connection by peer IP */
static struct rnet_conn *oob_find_acceptor(const char *peer_ip)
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

/* Insert connection into hash table */
static void insert_conn(struct rnet_conn *conn)
{
    uint32_t h = rnet_hash_ip(conn->peer_ip);
    pthread_mutex_lock(&g_rnet.conn_lock);
    conn->hash_next = g_rnet.conn_table[h];
    g_rnet.conn_table[h] = conn;
    pthread_mutex_unlock(&g_rnet.conn_lock);
}

static void apply_handshake(struct rnet_conn *conn,
                              const struct rnet_oob_handshake *hs)
{
    conn->remote_qpn         = hs->qpn;
    conn->remote_psn         = hs->psn;
    conn->remote_lid         = hs->lid;

    if (hs->gid_valid) {
        memcpy(conn->remote_gid.raw, hs->gid, 16);
        conn->use_gid = 1;
    } else {
        conn->use_gid = 0;
    }

    conn->remote_ring_base      = hs->ring_base_addr;
    conn->remote_ring_rkey      = hs->ring_rkey;
    conn->remote_ring_slot_size = hs->ring_slot_size;
    conn->remote_ring_num_slots = hs->ring_num_slots;
    conn->remote_free_credits   = hs->initial_credits;
    conn->remote_next_slot      = 0;
    conn->conn_epoch            = hs->conn_epoch;

    /* Allocate credit tracking bitmap (1 bit per remote slot) */
    uint32_t nslots = hs->ring_num_slots;
    if (nslots > 0) {
        size_t words = (nslots + 63) / 64;
        free(conn->remote_slot_bitmap);
        free(conn->task_by_slot);
        conn->remote_slot_bitmap = calloc(words, sizeof(uint64_t));
        conn->task_by_slot = calloc(nslots, sizeof(struct rnet_send_task *));
        if (conn->remote_slot_bitmap) {
            /* Mark first initial_credits slots as available */
            uint32_t credits = hs->initial_credits;
            if (credits > nslots) credits = nslots;
            for (uint32_t i = 0; i < credits; i++)
                conn->remote_slot_bitmap[i / 64] |= (1ULL << (i % 64));
        }
    }
}

/* -------------------------------------------------------------------------
 * Register OOB fd with epoll
 * ---------------------------------------------------------------------- */

static void oob_register_fd(struct rnet_conn *conn)
{
    struct epoll_event ev;

    if (conn->oob_registered)
        return;

    memset(&ev, 0, sizeof(ev));
    ev.events  = EPOLLIN | EPOLLERR | EPOLLHUP;
    ev.data.ptr = conn;  /* store conn pointer instead of fd for direct lookup */
    if (epoll_ctl(g_rnet.epoll_fd, EPOLL_CTL_ADD, conn->oob_fd, &ev) == 0)
        conn->oob_registered = 1;
}

static void oob_unregister_fd(struct rnet_conn *conn)
{
    if (!conn->oob_registered)
        return;
    epoll_ctl(g_rnet.epoll_fd, EPOLL_CTL_DEL, conn->oob_fd, NULL);
    conn->oob_registered = 0;
}

/* -------------------------------------------------------------------------
 * Finish connection setup after handshake
 * ---------------------------------------------------------------------- */

static int finish_acceptor_connection(struct rnet_conn *conn)
{
    int ret;

    ret = rnet_connect_qp(conn);
    if (ret) {
        fprintf(stderr, "rnet: acceptor connect_qp failed for %s: %s\n",
                conn->peer_ip, strerror(ret));
        return ret;
    }

    /* Pre-post recv WRs on the receive ring for this peer.
     * Find the ring allocated for this peer. */
    int ring_idx = -1;
    for (int i = 0; i < g_rnet.num_recv_rings; i++) {
        /* We match by checking if the ring is associated with this peer.
         * For now, rings are allocated in peer registration order, and
         * accept path matches by ring index == peer index.  We track this
         * via conn->peer_ip lookup. */
        (void)i;
    }

    /* Find the receive ring — it was created during accept for this peer */
    /* The ring is at recv_rings[peer_index]; we find the peer index */
    for (int i = 0; i < g_rnet.num_peers; i++) {
        if (strcmp(g_rnet.peers[i].ip, conn->peer_ip) == 0) {
            ring_idx = i;
            break;
        }
    }

    if (ring_idx >= 0 && ring_idx < g_rnet.num_recv_rings &&
        g_rnet.recv_rings[ring_idx]) {
        ret = rnet_recv_ring_post_recvs(g_rnet.recv_rings[ring_idx],
                                         conn->qp,
                                         g_rnet.cfg.recv_queue_depth);
        if (ret <= 0) {
            fprintf(stderr, "rnet: acceptor post_recvs failed for %s\n",
                    conn->peer_ip);
            return ENOMEM;
        }
    }

    pthread_mutex_lock(&conn->lock);
    conn->state          = CONN_CONNECTED;
    conn->last_heartbeat = time(NULL);
    pthread_mutex_unlock(&conn->lock);


    return 0;
}

static int finish_initiator_connection(struct rnet_conn *conn)
{
    int ret;

    ret = rnet_connect_qp(conn);
    if (ret) {
        fprintf(stderr, "rnet: initiator connect_qp failed for %s: %s\n",
                conn->peer_ip, strerror(ret));
        return ret;
    }

    /* Post recv WRs for credit-return messages on the initiator QP.
     * Credit returns use SEND_WITH_IMM, so zero-length recv buffers
     * suffice — the imm_data carries the slot_id. */
    for (uint32_t i = 0; i < g_rnet.cfg.recv_queue_depth; i++) {
        struct ibv_sge     sge;
        struct ibv_recv_wr wr, *bad_wr;

        memset(&sge, 0, sizeof(sge));
        sge.addr   = (uint64_t)(uintptr_t)g_rnet.send_pool.mem;
        sge.length = 0;
        sge.lkey   = g_rnet.send_pool.mr->lkey;

        memset(&wr, 0, sizeof(wr));
        wr.wr_id   = i;
        wr.sg_list = &sge;
        wr.num_sge = 1;

        if (ibv_post_recv(conn->qp, &wr, &bad_wr)) {
            fprintf(stderr, "rnet: initiator post_recv %u failed: %s\n",
                    i, strerror(errno));
            break;
        }
    }

    pthread_mutex_lock(&conn->lock);
    conn->state          = CONN_CONNECTED;
    conn->last_heartbeat = time(NULL);
    pthread_mutex_unlock(&conn->lock);


    /* Wake TX scheduler — credits are now available */
    rnet_sched_wake();

    return 0;
}

/* -------------------------------------------------------------------------
 * Accept a new inbound TCP connection (acceptor side)
 * ---------------------------------------------------------------------- */

static void accept_new_connection(int listen_fd)
{
    struct sockaddr_in peer_addr;
    socklen_t addr_len = sizeof(peer_addr);
    struct rnet_oob_handshake remote_hs, local_hs;
    struct rnet_conn *conn = NULL;
    char peer_ip[16];
    int fd, one = 1;
    ssize_t n;
    int peer_ring_idx = -1;

    fd = accept(listen_fd, (struct sockaddr *)&peer_addr, &addr_len);
    if (fd < 0) {
        if (errno != EAGAIN && errno != EWOULDBLOCK)
            perror("rnet: accept");
        return;
    }

    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    inet_ntop(AF_INET, &peer_addr.sin_addr, peer_ip, sizeof(peer_ip));

    fprintf(stderr, "rnet: incoming OOB connection from %s\n", peer_ip);

    /* Check if we already have an acceptor connection for this peer.
     * If the initiator is reconnecting, close our old QP and accept
     * the new one. */
    conn = oob_find_acceptor(peer_ip);
    if (conn && conn->state == CONN_CONNECTED) {
        fprintf(stderr, "rnet: acceptor to %s reconnecting (closing old QP)\n",
                peer_ip);
        pthread_mutex_lock(&conn->lock);
        conn->state = CONN_DISCONNECTED;
        if (conn->oob_fd >= 0) {
            close(conn->oob_fd);
            conn->oob_fd = -1;
            conn->oob_registered = 0;
        }
        rnet_destroy_qp(conn);
        pthread_mutex_unlock(&conn->lock);
    }

    /* Find or create the receive ring for this peer */
    for (int i = 0; i < g_rnet.num_peers; i++) {
        if (strcmp(g_rnet.peers[i].ip, peer_ip) == 0) {
            peer_ring_idx = i;
            break;
        }
    }
    if (peer_ring_idx < 0) {
        fprintf(stderr, "rnet: unregistered peer %s tried to connect\n",
                peer_ip);
        close(fd);
        return;
    }

    /* Create receive ring if not already done */
    if (!g_rnet.recv_rings[peer_ring_idx]) {
        struct rnet_recv_ring *ring = calloc(1, sizeof(*ring));
        if (!ring) {
            close(fd);
            return;
        }
        int ret = rnet_recv_ring_init(ring, g_rnet.pd,
                                       g_rnet.cfg.block_size,
                                       g_rnet.cfg.recv_slots_per_peer,
                                       g_rnet.cfg.initial_credits);
        if (ret) {
            free(ring);
            close(fd);
            return;
        }
        rnet_recv_ring_grant_initial(ring);
        g_rnet.recv_rings[peer_ring_idx] = ring;
        if (peer_ring_idx >= g_rnet.num_recv_rings)
            g_rnet.num_recv_rings = peer_ring_idx + 1;
    }

    /* Create new acceptor connection */
    if (!conn) {
        conn = calloc(1, sizeof(*conn) +
                      g_rnet.cfg.send_queue_depth * sizeof(struct rnet_send_task *));
        if (!conn) {
            close(fd);
            return;
        }
        strncpy(conn->peer_ip, peer_ip, sizeof(conn->peer_ip) - 1);
        pthread_mutex_init(&conn->lock, NULL);
        conn->is_initiator = 0;
        conn->oob_fd       = fd;
        conn->conn_epoch   = (uint32_t)time(NULL);

        if (rnet_create_qp(conn) != 0) {
            pthread_mutex_destroy(&conn->lock);
            free(conn);
            close(fd);
            return;
        }
        insert_conn(conn);
    } else {
        /* Reuse existing acceptor conn struct */
        pthread_mutex_lock(&conn->lock);
        conn->state    = CONN_ACCEPTING;
        conn->oob_fd   = fd;
        conn->conn_epoch = (uint32_t)time(NULL);
        pthread_mutex_unlock(&conn->lock);
        rnet_destroy_qp(conn);
        if (rnet_create_qp(conn) != 0) {
            close(fd);
            return;
        }
    }

    /* Receive remote handshake first (responder receives, then sends) */
    n = recv(fd, &remote_hs, sizeof(remote_hs), MSG_WAITALL);
    if (n != (ssize_t)sizeof(remote_hs)) {
        fprintf(stderr, "rnet: short handshake recv from %s\n", peer_ip);
        goto fail;
    }

    if (remote_hs.magic != RNET_MAGIC || remote_hs.version != RNET_VERSION) {
        fprintf(stderr, "rnet: bad magic/version from %s\n", peer_ip);
        goto fail;
    }

    apply_handshake(conn, &remote_hs);

    /* Build our handshake with receive ring advertisement */
    memset(&local_hs, 0, sizeof(local_hs));
    local_hs.magic   = RNET_MAGIC;
    local_hs.version = RNET_VERSION;
    local_hs.node_id = g_rnet.cfg.node_id;
    local_hs.qpn     = conn->local_qpn;
    local_hs.psn     = conn->local_psn;
    local_hs.lid     = g_rnet.local_lid;

    if (g_rnet.gid_index >= 0) {
        memcpy(local_hs.gid, g_rnet.local_gid.raw, 16);
        local_hs.gid_valid = 1;
    }

    if (g_rnet.cfg.local_ip)
        strncpy(local_hs.local_ip, g_rnet.cfg.local_ip,
                sizeof(local_hs.local_ip) - 1);

    local_hs.conn_epoch = conn->conn_epoch;

    /* Advertise our receive ring */
    struct rnet_recv_ring *ring = g_rnet.recv_rings[peer_ring_idx];
    local_hs.ring_base_addr  = (uint64_t)(uintptr_t)ring->mem;
    local_hs.ring_rkey       = ring->mr->rkey;
    local_hs.ring_slot_size  = ring->slot_size;
    local_hs.ring_num_slots  = ring->num_slots;
    local_hs.initial_credits = ring->initial_credits;

    n = send(fd, &local_hs, sizeof(local_hs), MSG_NOSIGNAL);
    if (n != (ssize_t)sizeof(local_hs)) {
        fprintf(stderr, "rnet: short handshake send to %s\n", peer_ip);
        goto fail;
    }

    if (finish_acceptor_connection(conn) != 0)
        goto fail;

    /* Register fd with epoll */
    oob_register_fd(conn);

    fprintf(stderr, "rnet: accepted directed QP from %s "
            "(ring: %u slots x %u bytes, credits=%u)\n",
            peer_ip, ring->num_slots, ring->slot_size, ring->initial_credits);
    return;

fail:
    pthread_mutex_lock(&conn->lock);
    conn->state = CONN_ERROR;
    pthread_mutex_unlock(&conn->lock);
    close(fd);
    conn->oob_fd = -1;
}

/* -------------------------------------------------------------------------
 * Initiator side: connect to remote peer
 * ---------------------------------------------------------------------- */

int rnet_oob_connect(struct rnet_conn *conn)
{
    struct sockaddr_in addr;
    struct rnet_oob_handshake local_hs, remote_hs;
    int fd, one = 1;
    ssize_t n;

    fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        perror("rnet: socket");
        return errno;
    }
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

    /* Bind to local IP if specified */
    if (g_rnet.cfg.local_ip && g_rnet.cfg.local_ip[0]) {
        struct sockaddr_in local_addr;
        memset(&local_addr, 0, sizeof(local_addr));
        local_addr.sin_family = AF_INET;
        local_addr.sin_port = 0;
        if (inet_pton(AF_INET, g_rnet.cfg.local_ip,
                      &local_addr.sin_addr) != 1) {
            fprintf(stderr, "rnet: invalid local_ip '%s'\n",
                    g_rnet.cfg.local_ip);
            close(fd);
            return EINVAL;
        }
        if (bind(fd, (struct sockaddr *)&local_addr,
                 sizeof(local_addr)) < 0) {
            fprintf(stderr, "rnet: bind local_ip %s failed: %s\n",
                    g_rnet.cfg.local_ip, strerror(errno));
            close(fd);
            return errno;
        }
    }

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(conn->peer_oob_port);
    if (inet_pton(AF_INET, conn->peer_ip, &addr.sin_addr) != 1) {
        fprintf(stderr, "rnet: invalid peer IP '%s'\n", conn->peer_ip);
        close(fd);
        return EINVAL;
    }

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        if (errno != ECONNREFUSED)
            fprintf(stderr, "rnet: connect to %s:%u failed: %s\n",
                    conn->peer_ip, conn->peer_oob_port, strerror(errno));
        close(fd);
        return errno;
    }

    conn->oob_fd = fd;

    /* Build and send handshake (initiator sends first).
     * We don't have a receive ring to advertise for this direction;
     * the remote side advertises its ring. */
    memset(&local_hs, 0, sizeof(local_hs));
    local_hs.magic   = RNET_MAGIC;
    local_hs.version = RNET_VERSION;
    local_hs.node_id = g_rnet.cfg.node_id;
    local_hs.qpn     = conn->local_qpn;
    local_hs.psn     = conn->local_psn;
    local_hs.lid     = g_rnet.local_lid;

    if (g_rnet.gid_index >= 0) {
        memcpy(local_hs.gid, g_rnet.local_gid.raw, 16);
        local_hs.gid_valid = 1;
    }

    if (g_rnet.cfg.local_ip)
        strncpy(local_hs.local_ip, g_rnet.cfg.local_ip,
                sizeof(local_hs.local_ip) - 1);

    local_hs.conn_epoch      = conn->conn_epoch;
    /* Initator doesn't advertise a ring — zero fields */
    local_hs.ring_base_addr  = 0;
    local_hs.ring_rkey       = 0;
    local_hs.ring_slot_size  = 0;
    local_hs.ring_num_slots  = 0;
    local_hs.initial_credits = 0;

    n = send(fd, &local_hs, sizeof(local_hs), MSG_NOSIGNAL);
    if (n != (ssize_t)sizeof(local_hs)) {
        fprintf(stderr, "rnet: short handshake send to %s\n", conn->peer_ip);
        close(fd);
        conn->oob_fd = -1;
        return EIO;
    }

    /* Receive responder's handshake (contains ring advertisement) */
    n = recv(fd, &remote_hs, sizeof(remote_hs), MSG_WAITALL);
    if (n != (ssize_t)sizeof(remote_hs)) {
        fprintf(stderr, "rnet: short handshake recv from %s\n",
                conn->peer_ip);
        close(fd);
        conn->oob_fd = -1;
        return EIO;
    }

    if (remote_hs.magic != RNET_MAGIC || remote_hs.version != RNET_VERSION) {
        fprintf(stderr, "rnet: bad handshake from %s\n", conn->peer_ip);
        close(fd);
        conn->oob_fd = -1;
        return EPROTO;
    }

    apply_handshake(conn, &remote_hs);

    if (finish_initiator_connection(conn) != 0) {
        close(fd);
        conn->oob_fd = -1;
        return EIO;
    }

    /* Register fd with epoll for heartbeat monitoring */
    oob_register_fd(conn);

    fprintf(stderr, "rnet: connected to %s (remote ring: %u slots x %u bytes, "
            "credits=%u)\n",
            conn->peer_ip,
            conn->remote_ring_num_slots, conn->remote_ring_slot_size,
            conn->remote_free_credits);
    return 0;
}

/* -------------------------------------------------------------------------
 * Heartbeat
 * ---------------------------------------------------------------------- */

void rnet_oob_send_heartbeat(struct rnet_conn *conn)
{
    /* For now, the OOB TCP connection being alive is the heartbeat.
     * We could send a small message, but epoll HUP detection suffices. */
    (void)conn;
}

/* -------------------------------------------------------------------------
 * Handle OOB data / disconnect on an established socket
 * ---------------------------------------------------------------------- */

static void handle_oob_event(struct rnet_conn *conn, uint32_t events)
{
    if (!conn)
        return;

    if (events & (EPOLLERR | EPOLLHUP)) {
        fprintf(stderr, "rnet: OOB error/hup for %s (fd=%d init=%d state=%d)\n",
                conn->peer_ip, conn->oob_fd, conn->is_initiator, conn->state);
        oob_unregister_fd(conn);
        close(conn->oob_fd);
        conn->oob_fd = -1;

        pthread_mutex_lock(&conn->lock);
        if (conn->state == CONN_CONNECTED)
            conn->state = CONN_ERROR;
        pthread_mutex_unlock(&conn->lock);
        return;
    }

    if (events & EPOLLIN) {
        /* Drain any data; a disconnect will manifest as 0-byte read */
        char buf[64];
        ssize_t n = recv(conn->oob_fd, buf, sizeof(buf), MSG_DONTWAIT);
        if (n == 0) {
            fprintf(stderr, "rnet: OOB closed by %s (fd=%d init=%d state=%d)\n",
                    conn->peer_ip, conn->oob_fd, conn->is_initiator, conn->state);
            oob_unregister_fd(conn);
            close(conn->oob_fd);
            conn->oob_fd = -1;
            pthread_mutex_lock(&conn->lock);
            if (conn->state == CONN_CONNECTED)
                conn->state = CONN_ERROR;
            pthread_mutex_unlock(&conn->lock);
        }
    }
}

/* -------------------------------------------------------------------------
 * Periodic heartbeat check
 * ---------------------------------------------------------------------- */

static void check_heartbeats(void)
{
    time_t now = time(NULL);

    for (int b = 0; b < RNET_CONN_HASH_SIZE; b++) {
        struct rnet_conn *c;
        pthread_mutex_lock(&g_rnet.conn_lock);
        c = g_rnet.conn_table[b];
        while (c) {
            if (c->state == CONN_CONNECTED &&
                c->last_heartbeat > 0 &&
                (now - c->last_heartbeat) > RNET_HB_TIMEOUT_SEC) {
                fprintf(stderr, "rnet: heartbeat timeout for %s\n",
                        c->peer_ip);
                pthread_mutex_lock(&c->lock);
                c->state = CONN_ERROR;
                pthread_mutex_unlock(&c->lock);
            }
            c = c->hash_next;
        }
        pthread_mutex_unlock(&g_rnet.conn_lock);
    }
}

/* -------------------------------------------------------------------------
 * OOB event loop (background thread)
 * ---------------------------------------------------------------------- */

static void *rnet_oob_loop(void *arg)
{
    struct epoll_event events[MAX_EPOLL_EVENTS];
    time_t last_hb = time(NULL);
    (void)arg;

    rnet_pin_thread_to_cpu(g_rnet.cfg.rnet_thread_cpu);

    while (g_rnet.running) {
        int n = epoll_wait(g_rnet.epoll_fd, events, MAX_EPOLL_EVENTS,
                           EPOLL_TIMEOUT_MS);

        if (n < 0) {
            if (errno == EINTR)
                continue;
            perror("rnet: epoll_wait");
            break;
        }

        for (int i = 0; i < n; i++) {
            if (events[i].data.ptr) {
                /* Connection socket event */
                struct rnet_conn *conn = events[i].data.ptr;
                handle_oob_event(conn, events[i].events);
            } else if (events[i].events & EPOLLIN) {
                /* Listen socket */
                accept_new_connection(g_rnet.oob_listen_fd);
            }
        }

        /* Periodic heartbeats */
        time_t now = time(NULL);
        if (now - last_hb >= RNET_HB_INTERVAL_SEC) {
            check_heartbeats();
            last_hb = now;
        }
    }

    return NULL;
}

/* -------------------------------------------------------------------------
 * OOB init / shutdown
 * ---------------------------------------------------------------------- */

int rnet_oob_init(void)
{
    struct sockaddr_in addr;
    struct epoll_event ev;
    int fd, one = 1;

    /* Create epoll */
    g_rnet.epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (g_rnet.epoll_fd < 0) {
        perror("rnet: epoll_create1");
        return errno;
    }

    /* TCP listen socket */
    fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        perror("rnet: socket");
        close(g_rnet.epoll_fd);
        g_rnet.epoll_fd = -1;
        return errno;
    }

    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    set_nonblocking(fd);

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    if (g_rnet.cfg.local_ip && g_rnet.cfg.local_ip[0]) {
        if (inet_pton(AF_INET, g_rnet.cfg.local_ip, &addr.sin_addr) != 1) {
            fprintf(stderr, "rnet: invalid local_ip '%s'\n",
                    g_rnet.cfg.local_ip);
            close(fd);
            close(g_rnet.epoll_fd);
            g_rnet.epoll_fd = -1;
            return EINVAL;
        }
    } else {
        addr.sin_addr.s_addr = INADDR_ANY;
    }
    addr.sin_port = htons(g_rnet.cfg.oob_listen_port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        fprintf(stderr, "rnet: bind %s:%u failed: %s\n",
                (g_rnet.cfg.local_ip && g_rnet.cfg.local_ip[0]) ?
                    g_rnet.cfg.local_ip : "0.0.0.0",
                g_rnet.cfg.oob_listen_port, strerror(errno));
        close(fd);
        close(g_rnet.epoll_fd);
        g_rnet.epoll_fd = -1;
        return errno;
    }

    if (listen(fd, 32) < 0) {
        perror("rnet: listen");
        close(fd);
        close(g_rnet.epoll_fd);
        g_rnet.epoll_fd = -1;
        return errno;
    }

    g_rnet.oob_listen_fd = fd;

    memset(&ev, 0, sizeof(ev));
    ev.events  = EPOLLIN;
    ev.data.ptr = NULL;  /* NULL ptr means listen fd */
    epoll_ctl(g_rnet.epoll_fd, EPOLL_CTL_ADD, fd, &ev);

    /* Spawn OOB thread */
    if (pthread_create(&g_rnet.oob_thread, NULL, rnet_oob_loop, NULL) != 0) {
        perror("rnet: pthread_create (oob)");
        close(fd);
        g_rnet.oob_listen_fd = -1;
        close(g_rnet.epoll_fd);
        g_rnet.epoll_fd = -1;
        return errno;
    }

    return 0;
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
