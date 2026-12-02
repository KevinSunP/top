/*
 * rnet.h — Public API for RNET Push-based RDMA Shuffle Communication
 *
 * This is the compatibility header used by top_host's parser and topology
 * stubs. It keeps the common RNET configuration fields; DPU-only monitoring
 * fields and counter APIs are intentionally absent. These process-local
 * structures are not transmitted between Host and DPU.
 *
 * RNET provides push-only semantics over RDMA for MapReduce shuffle
 * operations.  The data path uses RDMA_WRITE_WITH_IMM and the control
 * path uses TCP/OOB for bootstrap and RDMA SEND/RECV for credit return.
 */

#ifndef TOP_HOST_RNET_H
#define TOP_HOST_RNET_H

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
 * Defaults (shared with rnet_internal.h for top_dpu)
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
    double      send_high_watermark; /* TOP congestion threshold, (0, 1] */
    uint32_t    recv_slots_per_peer; /* receive slots per source peer */

    /* ---- Flow control ---- */
    uint32_t    initial_credits;    /* slots initially granted per sender */

    /* ---- Queue depths ---- */
    uint32_t    send_queue_depth;   /* QP SQ depth */
    uint32_t    recv_queue_depth;   /* QP RQ depth */
    uint32_t    max_pending_per_peer; /* max queued sends per peer */

    /* Optional upper bound for the network rate estimator, in bytes per second. */
    uint64_t    link_rate_bytes_per_sec;

    /* ---- Optional aggregate data-rate limiter ----
     * A deliberately imposed cap, off at 0.  Unrelated to the field above:
     * capacity is observed, a limit is chosen.
     */
    uint64_t    rate_limit_bytes_per_sec; /* 0 = unlimited */
    uint64_t    rate_limit_burst_bytes;   /* defaults to one block */

    /* ---- Thread affinity ---- */
    int         rnet_thread_cpu;    /* CPU core for internal threads, -1 = no pinning */
};

/* -------------------------------------------------------------------------
 * Block flags
 * ---------------------------------------------------------------------- */

#define RNET_FLAG_END_OF_PARTITION  (1u << 0)
#define RNET_FLAG_END_OF_MAP        (1u << 1)
#define RNET_FLAG_END_OF_SHUFFLE    (1u << 2)

/* -------------------------------------------------------------------------
 * Callback types
 * ---------------------------------------------------------------------- */

typedef void (*rnet_push_cb_t)(int status, void *ctx);

typedef void (*rnet_recv_cb_t)(int mid, int rid, int bid,
                                const void *payload, size_t payload_len,
                                uint32_t flags, const char *src_ip);

/* -------------------------------------------------------------------------
 * Library lifecycle
 * ---------------------------------------------------------------------- */

int  rnet_init(const struct rnet_config *config);
int  rnet_start(void);
void rnet_shutdown(void);

/* -------------------------------------------------------------------------
 * Peer registration
 * ---------------------------------------------------------------------- */

int rnet_register_peer(const char *peer_ip, uint16_t peer_oob_port);

/* -------------------------------------------------------------------------
 * Handler registration
 * ---------------------------------------------------------------------- */

void rnet_set_recv_callback(rnet_recv_cb_t cb);

/* -------------------------------------------------------------------------
 * Data-plane: push
 * ---------------------------------------------------------------------- */

int rnet_push(const char *dst_ip,
              int mid, int rid, int bid,
              const void *payload, size_t payload_len,
              uint32_t flags,
              rnet_push_cb_t cb, void *ctx);

#ifdef __cplusplus
}
#endif

#endif /* TOP_HOST_RNET_H */
