/*
 * rnet.h — Public API for RNET Push-based RDMA Shuffle Communication
 *
 * RNET provides push-only semantics over RDMA for MapReduce shuffle
 * operations.  The data path uses RDMA_WRITE_WITH_IMM and the control
 * path uses TCP/OOB for bootstrap and RDMA SEND/RECV for credit return.
 *
 * Design principles:
 *   - Push-only: sender pushes blocks to receiver's pre-registered
 *     receive-slot rings.  No per-block remote allocation.
 *   - Credit-based flow control: receiver grants slot credits; sender
 *     may write only into slots for which it holds valid credits.
 *   - Directed QPs: one RC QP per ordered (src->dst) pair.  Only the
 *     source initiates.
 *   - WRITE_WITH_IMM: immediate data identifies the remote slot.
 *     Block metadata is written inline with the payload.
 */

#ifndef RNET_H
#define RNET_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* -------------------------------------------------------------------------
 * Compile-time limits
 * ---------------------------------------------------------------------- */

#define RNET_MAX_PEERS           16
#define RNET_MAX_BLOCK_SIZE      (2u << 20)   /* 2 MiB max */

/* -------------------------------------------------------------------------
 * GID selection
 * ---------------------------------------------------------------------- */

#define RNET_GID_INDEX_AUTO (-2)  /* discover RoCEv2 GID for local_ip */
#define RNET_GID_INDEX_IB   (-1)  /* use IB LID mode */

/* -------------------------------------------------------------------------
 * Compile-time defaults (mirrored from rnet_internal.h)
 * ---------------------------------------------------------------------- */

#define RNET_DEFAULT_OOB_PORT       7474
#define RNET_DEFAULT_QUEUE_DEPTH    128
#define RNET_DEFAULT_INITIAL_CREDITS 16
#define RNET_DEFAULT_BLOCK_SIZE     65536
#define RNET_DEFAULT_SEND_BLOCKS    128
#define RNET_DEFAULT_RECV_SLOTS     64

/* -------------------------------------------------------------------------
 * Configuration
 * ---------------------------------------------------------------------- */

struct rnet_config {
    /* ---- Identity and topology ---- */
    int         node_id;            /* stable unique node id */
    const char *local_ip;           /* dotted-decimal IPv4 for OOB bind */
    const char *dev_name;           /* RDMA device name, NULL = auto */
    uint8_t     port_num;           /* RDMA port (1-based), 0 = auto */
    uint16_t    oob_listen_port;    /* local TCP listen port */
    int         gid_index;          /* GID table index or RNET_GID_INDEX_* */

    /* ---- Buffer configuration ---- */
    uint32_t    block_size;         /* fixed max block size (meta + payload) */
    uint32_t    send_pool_blocks;   /* local send-pool block count */
    uint32_t    recv_slots_per_peer; /* receive slots per source peer */

    /* ---- Flow control ---- */
    uint32_t    initial_credits;    /* slots initially granted per sender */

    /* ---- Queue depths ---- */
    uint32_t    send_queue_depth;   /* QP SQ depth */
    uint32_t    recv_queue_depth;   /* QP RQ depth */
    uint32_t    max_pending_per_peer; /* max queued sends per peer */

    /* ---- Thread affinity ---- */
    int         rnet_thread_cpu;    /* CPU core for internal threads, -1 = no pinning */
};

/* -------------------------------------------------------------------------
 * Block flags (passed to rnet_push, received in rnet_recv_cb_t)
 * ---------------------------------------------------------------------- */

#define RNET_FLAG_END_OF_PARTITION  (1u << 0)
#define RNET_FLAG_END_OF_MAP        (1u << 1)
#define RNET_FLAG_END_OF_SHUFFLE    (1u << 2)

/* -------------------------------------------------------------------------
 * Callback types
 * ---------------------------------------------------------------------- */

/*
 * rnet_push_cb_t — completion callback for rnet_push()
 *   status : 0 = RNET has delivered the block to the remote receive ring
 *                 and the remote side has acknowledged credit return.
 *            non-zero = errno value on failure.
 *   ctx    : opaque context pointer from rnet_push()
 *
 * NOTE: This callback fires after the remote receiver has consumed the block
 * and returned the slot credit.  It means the remote slot is reusable.
 */
typedef void (*rnet_push_cb_t)(int status, void *ctx);

/*
 * rnet_recv_cb_t — invoked when a block arrives from a remote sender
 *   mid, rid, bid : block identity from the sender
 *   payload       : pointer to the payload (valid only during callback)
 *   payload_len   : bytes of valid payload
 *   flags         : block flags from the sender
 *   src_ip        : dotted-decimal IPv4 of the sender
 *
 * The application may read/copy the payload during the callback.
 * It must not retain the pointer after the callback returns.
 */
typedef void (*rnet_recv_cb_t)(int mid, int rid, int bid,
                                const void *payload, size_t payload_len,
                                uint32_t flags, const char *src_ip);

/* -------------------------------------------------------------------------
 * Library lifecycle
 * ---------------------------------------------------------------------- */

/*
 * rnet_init — initialise the library
 *
 * Opens the RDMA device, allocates and registers buffer pools, creates
 * the OOB TCP listener.  After this call the library is in INITIALIZED
 * state.  Call rnet_start() to begin communication.
 *
 * Returns 0 on success, errno on failure.
 */
int rnet_init(const struct rnet_config *config);

/*
 * rnet_start — start background threads and begin accepting connections
 *
 * Spawns three internal threads:
 *   1. OOB thread       — TCP accept/connect, QP handshake, heartbeat
 *   2. TX scheduler     — round-robin dispatch of pending sends
 *   3. Completion thread — CQ poll, callback dispatch, credit return
 *
 * After this call the library enters RUNNING state and can accept
 * rnet_push() calls.
 *
 * Returns 0 on success, errno on failure.
 */
int rnet_start(void);

/*
 * rnet_shutdown — tear down the library
 *
 * Flushes pending operations, destroys all QPs, closes all TCP
 * connections, deregisters and frees buffer pools, joins all
 * background threads.
 */
void rnet_shutdown(void);

/* -------------------------------------------------------------------------
 * Peer registration
 * ---------------------------------------------------------------------- */

/*
 * rnet_register_peer — register a remote peer
 *
 * Must be called after rnet_init() and before rnet_start().
 * peer_oob_port is the TCP port the peer listens on for OOB connections.
 *
 * Returns 0 on success, errno on failure.
 */
int rnet_register_peer(const char *peer_ip, uint16_t peer_oob_port);

/* -------------------------------------------------------------------------
 * Handler registration
 * ---------------------------------------------------------------------- */

/*
 * rnet_set_recv_callback — register the receive handler
 *
 * Must be called before rnet_start().  The callback is invoked from the
 * completion thread when a block arrives.  Keep the callback fast;
 * offload heavy work to application threads.
 */
void rnet_set_recv_callback(rnet_recv_cb_t cb);

/* -------------------------------------------------------------------------
 * Data-plane: push
 * ---------------------------------------------------------------------- */

/*
 * rnet_push — push a shuffle block to a remote peer
 *
 * RNET copies the payload into an internal registered send buffer and
 * enqueues the block for transmission.  The caller retains ownership of
 * the payload buffer.
 *
 * Parameters:
 *   dst_ip      : dotted-decimal IPv4 of the destination
 *   mid, rid, bid : mapper, reducer, and block identifiers
 *   payload     : application data to send (copied internally)
 *   payload_len : bytes of payload (must fit in block_size - metadata)
 *   flags       : application-defined flags (e.g. END_OF_PARTITION)
 *   cb          : completion callback (called when remote consumes block)
 *   ctx         : opaque pointer passed to cb
 *
 * Returns 0 on success (RNET accepted the block).  On failure returns:
 *   EINVAL  : bad arguments or library not RUNNING
 *   ENOSPC  : per-peer or global queue full
 *   ENOMEM  : no send-pool buffer available
 *   EMSGSIZE: payload_len exceeds max payload capacity
 */
int rnet_push(const char *dst_ip,
              int mid, int rid, int bid,
              const void *payload, size_t payload_len,
              uint32_t flags,
              rnet_push_cb_t cb, void *ctx);

#ifdef __cplusplus
}
#endif

#endif /* RNET_H */
