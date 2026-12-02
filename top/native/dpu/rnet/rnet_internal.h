/*
 * rnet_internal.h — Internal structures and declarations for RNET
 *
 * Not part of the public API.  Included by rnet.c, rnet_buf.c,
 * rnet_rdma.c, and rnet_oob.c.
 */

#ifndef RNET_INTERNAL_H
#define RNET_INTERNAL_H

#include <stdint.h>
#include <stddef.h>
#include <stdatomic.h>
#include <pthread.h>
#include <time.h>
#include <infiniband/verbs.h>

#include <rnet/rnet.h>
#include <mempool/mempool.h>

/* -------------------------------------------------------------------------
 * Compile-time constants
 * ---------------------------------------------------------------------- */

#define RNET_DEFAULT_OOB_PORT       7474
#define RNET_DEFAULT_QUEUE_DEPTH    128
#define RNET_DEFAULT_INITIAL_CREDITS 16
#define RNET_DEFAULT_BLOCK_SIZE     65536
#define RNET_DEFAULT_SEND_BLOCKS    128
#define RNET_DEFAULT_RECV_SLOTS     64

#define RNET_CQ_DEPTH               1024
#define RNET_MAX_INLINE             256
#define RNET_CONN_HASH_SIZE         64
#define RNET_MAX_CONNS              64

#define RNET_HB_INTERVAL_SEC        5
#define RNET_HB_TIMEOUT_SEC         300
#define RNET_OOB_HANDSHAKE_TIMEOUT_SEC 15

#define RNET_POLL_BATCH             64
#define RNET_SIG_INTERVAL           8       /* signal every N-th RDMA WRITE */

#define RNET_CREDIT_MSG_SIZE        64      /* small inline SEND for credits */
#define RNET_IMM_SLOT_BITS          16
#define RNET_IMM_SLOT_MASK          ((1u << RNET_IMM_SLOT_BITS) - 1u)

static inline uint32_t rnet_imm_encode(uint32_t epoch, uint32_t slot_id)
{
    return ((epoch & RNET_IMM_SLOT_MASK) << RNET_IMM_SLOT_BITS) |
        (slot_id & RNET_IMM_SLOT_MASK);
}

static inline uint32_t rnet_imm_epoch(uint32_t imm_data)
{
    return imm_data >> RNET_IMM_SLOT_BITS;
}

static inline uint32_t rnet_imm_slot(uint32_t imm_data)
{
    return imm_data & RNET_IMM_SLOT_MASK;
}

/* -------------------------------------------------------------------------
 * Block metadata (on-wire format — fixed-width, ABI-independent)
 * ---------------------------------------------------------------------- */

#define RNET_MAGIC      0x524E4554u  /* "RNET" */
#define RNET_VERSION    1u

#define RNET_FLAG_END_OF_PARTITION  (1u << 0)
#define RNET_FLAG_END_OF_MAP        (1u << 1)
#define RNET_FLAG_END_OF_SHUFFLE    (1u << 2)

struct rnet_block_meta {
    uint32_t magic;           /* RNET_MAGIC */
    uint32_t version;         /* protocol version */
    int32_t  sid;             /* shuffle / stage id */
    int32_t  mid;             /* mapper id */
    int32_t  rid;             /* reducer id */
    int32_t  bid;             /* block id */
    uint32_t payload_size;    /* bytes of payload following metadata */
    uint32_t num_kv;          /* key-value pair count hint */
    uint32_t flags;           /* RNET_FLAG_* */
    uint32_t pad;             /* alignment to 48 bytes */
};

#define RNET_META_SIZE  sizeof(struct rnet_block_meta)

static inline uint32_t rnet_max_payload(uint32_t block_size)
{
    return (block_size > RNET_META_SIZE) ? (block_size - RNET_META_SIZE) : 0;
}

static inline uint32_t rnet_total_block_size(uint32_t payload_size)
{
    return RNET_META_SIZE + payload_size;
}

/* -------------------------------------------------------------------------
 * Credit-return control message (sent via RDMA SEND inline)
 * ---------------------------------------------------------------------- */

#define CREDIT_MSG_MAGIC  0x43524454u  /* "CRDT" */

struct rnet_credit_msg {
    uint32_t magic;           /* CREDIT_MSG_MAGIC */
    uint32_t slot_id;         /* returned slot */
    uint32_t conn_epoch;      /* connection epoch for stale detection */
    uint32_t pad;
};

/* -------------------------------------------------------------------------
 * OOB handshake wire format
 * ---------------------------------------------------------------------- */

struct rnet_oob_handshake {
    uint32_t magic;              /* RNET_MAGIC */
    uint32_t version;            /* RNET_VERSION */
    int32_t  node_id;            /* sender's node id */

    /* QP parameters */
    uint32_t qpn;
    uint32_t psn;
    uint16_t lid;
    uint8_t  gid[16];
    uint8_t  gid_valid;
    uint8_t  pad[3];

    /* Receive ring advertisement */
    uint64_t ring_base_addr;     /* base VA of receive-slot ring */
    uint32_t ring_rkey;          /* rkey for the ring MR */
    uint32_t ring_slot_size;     /* bytes per slot */
    uint32_t ring_num_slots;     /* total slots */
    uint32_t initial_credits;    /* initially granted credits */

    /* Connection direction */
    uint32_t conn_epoch;         /* epoch for this connection attempt */

    char     local_ip[16];       /* null-terminated source IP for identity */
    uint32_t pad2;
};

/* -------------------------------------------------------------------------
 * Runtime states
 * ---------------------------------------------------------------------- */

typedef enum {
    RNET_UNINITIALIZED = 0,
    RNET_INITIALIZED,
    RNET_STARTING,
    RNET_RUNNING,
    RNET_DRAINING,
    RNET_STOPPING,
    RNET_STOPPED,
    RNET_ERROR,
} rnet_runtime_state_t;

/* -------------------------------------------------------------------------
 * Directed connection states
 * ---------------------------------------------------------------------- */

typedef enum {
    CONN_DISCONNECTED       = 0,
    CONN_CONNECTING         = 1,  /* source initiated OOB + QP creation */
    CONN_ACCEPTING          = 2,  /* destination handling incoming request */
    CONN_METADATA_EXCHANGING = 3, /* exchanging QP params + ring info + credits */
    CONN_CONNECTED          = 4,  /* QP ready, data may flow */
    CONN_DRAINING           = 5,  /* no new data, in-flight still handled */
    CONN_ERROR              = 6,  /* QP or connection failed */
    CONN_RECONNECT_WAIT     = 7,  /* waiting before retry */
    CONN_CLOSED             = 8,
} rnet_conn_state_t;

typedef enum {
    OOB_PHASE_NONE = 0,
    OOB_PHASE_CONNECTING,
    OOB_PHASE_INIT_SEND_HANDSHAKE,
    OOB_PHASE_INIT_RECV_HANDSHAKE,
    OOB_PHASE_ACCEPT_RECV_HANDSHAKE,
    OOB_PHASE_ACCEPT_SEND_HANDSHAKE,
    OOB_PHASE_CONNECTED,
} rnet_oob_phase_t;

/* -------------------------------------------------------------------------
 * Send task states
 * ---------------------------------------------------------------------- */

typedef enum {
    TASK_SUBMITTED        = 0,
    TASK_BUFFERED         = 1,
    TASK_QUEUED           = 2,
    TASK_BLOCKED_NO_CONN  = 3,
    TASK_BLOCKED_NO_CREDIT = 4,
    TASK_BLOCKED_SQ_FULL  = 5,
    TASK_POSTED           = 6,
    TASK_COMPLETED_LOCAL  = 7,
    TASK_FAILED           = 8,
    TASK_CANCELLED        = 9,
} rnet_task_state_t;

/* -------------------------------------------------------------------------
 * Send pool block states
 * ---------------------------------------------------------------------- */

typedef enum {
    SEND_BLOCK_FREE          = 0,
    SEND_BLOCK_FILLING       = 1,
    SEND_BLOCK_QUEUED        = 2,
    SEND_BLOCK_IN_FLIGHT     = 3,
    SEND_BLOCK_CALLBACK_PENDING = 4,
} rnet_send_block_state_t;

/* -------------------------------------------------------------------------
 * Receive slot states (receiver-side)
 * ---------------------------------------------------------------------- */

typedef enum {
    SLOT_FREE_LOCAL         = 0,  /* available, may be granted to sender */
    SLOT_GRANTED_TO_SENDER  = 1,  /* sender has credit for this slot */
    SLOT_WRITTEN            = 2,  /* WRITE_WITH_IMM observed */
    SLOT_DELIVERING         = 3,  /* callback is using this slot */
    SLOT_CONSUMED           = 4,  /* callback completed, ready for recycle */
    SLOT_CREDIT_RETURNING   = 5,  /* credit return in progress */
} rnet_slot_state_t;

/* -------------------------------------------------------------------------
 * Receive slot
 * ---------------------------------------------------------------------- */

struct rnet_recv_slot {
    rnet_slot_state_t state;
    /* The slot data lives at: ring_base + slot_idx * slot_size */
};

/* -------------------------------------------------------------------------
 * Receive-slot ring (per source peer, per direction)
 * ---------------------------------------------------------------------- */

struct rnet_recv_ring {
    void            *mem;           /* registered memory region */
    size_t           total_size;    /* = num_slots * slot_size */
    uint32_t         slot_size;
    uint32_t         num_slots;
    uint32_t         initial_credits;
    uint32_t         granted_count; /* how many are currently GRANTED */
    uint32_t         free_local_count; /* how many are FREE_LOCAL */
    struct ibv_mr   *mr;           /* single MR covering mem */

    /* Per-slot state */
    struct rnet_recv_slot *slots;   /* array of num_slots */

    /* Pre-posted recv WR tracking: we keep recv_queue_depth recv WRs
     * posted.  Each recv WR completion is a WRITE_WITH_IMM notification. */
    int              recvs_posted;

    pthread_mutex_t  lock;
};

/* -------------------------------------------------------------------------
 * Send pool
 * ---------------------------------------------------------------------- */

struct rnet_send_pool {
    void            *mem;           /* registered memory */
    size_t           total_size;    /* = num_blocks * block_size */
    uint32_t         block_size;
    uint32_t         num_blocks;
    struct ibv_mr   *mr;
    mempool_t       *mp;           /* lock-free bitmap allocator */

    /* Per-block state tracking (indices into mem) */
    _Atomic(uint32_t) *block_states; /* rnet_send_block_state_t per block */
    _Atomic(uint32_t) allocated_blocks;
};

/* -------------------------------------------------------------------------
 * Send task (one per rnet_push call)
 * ---------------------------------------------------------------------- */

struct rnet_send_task {
    int observation_posted;
    struct rnet_send_task *next;     /* queue link */
    /* Uncommitted reservations, protected by reserved_conn->lock. */
    struct rnet_conn *reserved_conn;
    struct rnet_send_task *reserved_prev;
    struct rnet_send_task *reserved_next;

    /* Identity */
    int32_t        mid;
    int32_t        rid;
    int32_t        bid;
    uint32_t       flags;

    /* Buffer: points into send_pool.mem */
    void          *send_buf;         /* RNET-owned block (meta + payload) */
    uint32_t       total_len;        /* RNET_META_SIZE + payload_size */
    uint32_t       monitored_len;

    /* State */
    rnet_task_state_t state;
    uint32_t       seq;             /* per-connection sequence number */

    /* Remote slot consumed */
    uint32_t       remote_slot;
    uint8_t        local_complete;
    uint8_t        credit_returned;
    uint8_t        cb_fired;
    uint8_t        pending_accounted;

    /* User callback */
    rnet_push_cb_t cb;
    void          *cb_ctx;
};

/* -------------------------------------------------------------------------
 * Directed connection
 * ---------------------------------------------------------------------- */

struct rnet_conn {
    char            peer_ip[16];
    uint16_t        peer_oob_port;    /* peer's OOB TCP listen port */
    int             is_initiator;     /* 1 = we created this QP (src->dst) */

    /* Connection state */
    rnet_conn_state_t state;
    uint32_t        local_epoch;
    uint32_t        peer_epoch;

    /* RDMA QP */
    struct ibv_qp  *qp;
    uint32_t        local_qpn;
    uint32_t        remote_qpn;
    uint32_t        local_psn;
    uint32_t        remote_psn;
    uint16_t        remote_lid;
    union ibv_gid   remote_gid;
    uint8_t         use_gid;

    /* Remote receive ring info (only valid for initiator / src->dst) */
    uint64_t        remote_ring_base;
    uint32_t        remote_ring_rkey;
    uint32_t        remote_ring_slot_size;
    uint32_t        remote_ring_num_slots;

    /* Credit tracking (sender-side view of remote slots) */
    uint32_t        remote_free_credits;  /* count of available remote slots */
    uint32_t        remote_next_slot;     /* round-robin next slot to try */
    uint64_t       *remote_slot_bitmap;   /* 1=available (allocated separately) */
    struct rnet_send_task **task_by_slot;  /* slot->task mapping for credit return (allocated separately) */

    /* Sequence numbers */
    uint32_t        send_seq;
    uint32_t        recv_seq;
    uint32_t        last_local_cqe_seq;
    int             have_local_cqe_seq;

    /* Selective signaling counter */
    int             sig_counter;
    uint32_t        sq_posted;

    /* ---- Pending send queue ---- */
    struct rnet_send_task *send_head;
    struct rnet_send_task *send_tail;
    int             send_depth;
    struct rnet_send_task *reserved_head;
    int             reserved_depth; /* send_depth + reserved_depth <= limit */
    int             needs_drain;
    _Atomic(uint64_t) sent_bytes;  /* successfully posted WRITE_WITH_IMM bytes */

    /* ---- Connection retry ---- */
    time_t          last_retry_time;
    int             retry_backoff_sec;

    /* OOB TCP */
    int             oob_fd;
    time_t          last_heartbeat;
    int             oob_registered;   /* 1 = fd added to epoll */
    rnet_oob_phase_t oob_phase;
    uint64_t        oob_deadline_ns;
    size_t          oob_tx_len;
    size_t          oob_tx_off;
    size_t          oob_rx_off;
    struct rnet_oob_handshake oob_tx_handshake;
    struct rnet_oob_handshake oob_rx_handshake;

    pthread_mutex_t lock;
    struct rnet_conn *hash_next;      /* chaining in g_rnet.conn_table */

    /* ---- In-flight table (indexed by seq % send_queue_depth) ----
     * MUST be last: flexible array member */
    struct rnet_send_task *inflight[];
};

/* -------------------------------------------------------------------------
 * Peer registration entry
 * ---------------------------------------------------------------------- */

struct rnet_peer_entry {
    char     ip[16];
    uint16_t oob_port;
    int      node_id;
};

/* -------------------------------------------------------------------------
 * Global library context
 * ---------------------------------------------------------------------- */

struct rnet_ctx {
    /* Runtime state */
    rnet_runtime_state_t state;
    volatile int         running;

    /* RDMA resources */
    struct ibv_context  *ibv_ctx;
    struct ibv_pd       *pd;
    struct ibv_cq       *cq;
    uint8_t              port_num;
    uint8_t              active_mtu;
    uint16_t             local_lid;
    union ibv_gid        local_gid;
    int                  gid_index;

    /* Buffer pools */
    struct rnet_send_pool send_pool;

    /* Receive-slot rings — one per source peer (for incoming data).
     * Indexed by peer table slot, not IP hash.  One ring per registered peer. */
    struct rnet_recv_ring *recv_rings[RNET_MAX_PEERS];
    int                    num_recv_rings;

    /* Connection table — hash by peer_ip, includes both initiator and
     * acceptor connections.  A fully connected pair (A,B) has two entries:
     * one where A is initiator (A->B) and one where B is initiator (B->A). */
    struct rnet_conn    *conn_table[RNET_CONN_HASH_SIZE];
    pthread_mutex_t      conn_lock;

    /* Registered peers */
    struct rnet_peer_entry peers[RNET_MAX_PEERS];
    int                    num_peers;

    /* OOB / epoll */
    int                  oob_listen_fd;
    int                  epoll_fd;

    /* Threads */
    pthread_t            oob_thread;
    pthread_t            tx_sched_thread;
    pthread_t            completion_thread;

    /* User callbacks */
    rnet_recv_cb_t      recv_cb;

    /* Configuration (copy) */
    struct rnet_config   cfg;
    char                 dev_name_buf[64];
    char                 local_ip_buf[16];
    _Atomic(uint64_t)    sent_bytes;
    _Atomic(uint64_t)    sent_payload_bytes;
    _Atomic(uint64_t)    completed_payload_bytes;
    _Atomic(uint64_t)    pending_payload_bytes;
    _Atomic(uint64_t)    completed_bytes;
    _Atomic(uint64_t)    pending_bytes;
    _Atomic(uint64_t)    rate_limit_wait_ns;

    /* Time the TX scheduler had nothing queued on any connection.  Blocking
     * on credits, on a full send queue or on the rate limiter is NOT idle:
     * the stage was trying, and a rate estimator has to divide by the time
     * spent trying if it wants a capacity rather than a utilisation. */
    _Atomic(uint64_t)    tx_idle_ns;

    /* Owned by the single TX scheduler thread.  Long double avoids losing
     * sub-byte refill precision at low configured rates. */
    long double          rate_tokens;
    uint64_t             rate_last_ns;
    _Atomic(uint64_t)     requested_rate;
    pthread_mutex_t       observation_lock;
    struct rnet_observation observation;
};

extern struct rnet_ctx g_rnet;

/* -------------------------------------------------------------------------
 * Cross-module function declarations
 * ---------------------------------------------------------------------- */

/* rnet_buf.c */
int  rnet_send_pool_init(struct rnet_send_pool *pool, struct ibv_pd *pd,
                          uint32_t block_size, uint32_t num_blocks);
void rnet_send_pool_destroy(struct rnet_send_pool *pool);
void *rnet_send_pool_alloc(struct rnet_send_pool *pool);
void  rnet_send_pool_free(struct rnet_send_pool *pool, void *buf);
int   rnet_send_pool_index(struct rnet_send_pool *pool, void *buf);

int  rnet_recv_ring_init(struct rnet_recv_ring *ring, struct ibv_pd *pd,
                          uint32_t slot_size, uint32_t num_slots,
                          uint32_t initial_credits);
void rnet_recv_ring_destroy(struct rnet_recv_ring *ring);
int  rnet_recv_ring_grant_initial(struct rnet_recv_ring *ring);
int  rnet_recv_ring_reset(struct rnet_recv_ring *ring);
int  rnet_recv_ring_claim_slot(struct rnet_recv_ring *ring, uint32_t slot_id);
int  rnet_recv_ring_deliver_slot(struct rnet_recv_ring *ring, uint32_t slot_id);
int  rnet_recv_ring_consume_slot(struct rnet_recv_ring *ring, uint32_t slot_id);
int  rnet_recv_ring_release_slot(struct rnet_recv_ring *ring, uint32_t slot_id);
void *rnet_recv_ring_slot_ptr(struct rnet_recv_ring *ring, uint32_t slot_id);
int  rnet_recv_ring_post_recvs(struct rnet_recv_ring *ring, struct ibv_qp *qp,
                                uint32_t recv_queue_depth);
int  rnet_recv_ring_repost_recv(struct rnet_recv_ring *ring,
                                 struct ibv_qp *qp, uint32_t slot_id);

/* rnet_rdma.c */
int  rnet_rdma_init(void);
void rnet_rdma_shutdown(void);
int  rnet_create_qp(struct rnet_conn *conn);
int  rnet_connect_qp(struct rnet_conn *conn);
void rnet_destroy_qp(struct rnet_conn *conn);
int  rnet_post_write_imm(struct rnet_conn *conn,
                          void *local_buf, uint32_t len, uint32_t lkey,
                          uint64_t remote_addr, uint32_t rkey,
                          uint32_t imm_data, uint64_t wr_id,
                          unsigned int send_flags);
int  rnet_post_send_credit(struct rnet_conn *conn,
                            uint32_t slot_id, uint32_t conn_epoch);

/* rnet_oob.c */
int  rnet_oob_init(void);
void rnet_oob_shutdown(void);
int  rnet_oob_connect(struct rnet_conn *conn);
void rnet_oob_send_heartbeat(struct rnet_conn *conn);

/* rnet.c */
struct rnet_conn *rnet_get_or_create_initiator_conn(const char *peer_ip);
struct rnet_conn *rnet_find_acceptor_conn(const char *peer_ip);
void rnet_sched_wake(void);
void rnet_connection_fail(struct rnet_conn *conn, int status);

/* Thread pinning */
void rnet_pin_thread_to_cpu(int cpu);

/* Utility */
static inline uint32_t rnet_hash_ip(const char *ip)
{
    uint32_t h = 5381;
    const unsigned char *p = (const unsigned char *)ip;
    while (*p)
        h = h * 33 ^ *p++;
    return h % RNET_CONN_HASH_SIZE;
}

#endif /* RNET_INTERNAL_H */
