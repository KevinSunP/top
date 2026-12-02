/*
 * rnet_rdma.c — RDMA resource management and data path posting for RNET
 *
 * Handles: device open, PD, CQ, QP create/modify/destroy,
 * RDMA_WRITE_WITH_IMM posting (data path), and RDMA SEND posting
 * (credit return / control path).
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <arpa/inet.h>

#include <rnet/rnet_internal.h>

/* -------------------------------------------------------------------------
 * GID helpers
 * ---------------------------------------------------------------------- */

static int gid_is_zero(const union ibv_gid *gid)
{
    static const uint8_t zeros[16] = {0};
    return memcmp(gid->raw, zeros, sizeof(zeros)) == 0;
}

static int gid_matches_ipv4(const union ibv_gid *gid,
                             const struct in_addr *addr)
{
    const uint8_t *ip = (const uint8_t *)&addr->s_addr;
    return gid->raw[12] == ip[0] &&
           gid->raw[13] == ip[1] &&
           gid->raw[14] == ip[2] &&
           gid->raw[15] == ip[3];
}

static void print_gid(const char *prefix, int gid_index,
                       const union ibv_gid *gid)
{
    fprintf(stderr,
            "%s GID[%d] %02x%02x:%02x%02x:%02x%02x:%02x%02x:"
            "%02x%02x:%02x%02x:%02x%02x:%02x%02x\n",
            prefix, gid_index,
            gid->raw[0], gid->raw[1],
            gid->raw[2], gid->raw[3],
            gid->raw[4], gid->raw[5],
            gid->raw[6], gid->raw[7],
            gid->raw[8], gid->raw[9],
            gid->raw[10], gid->raw[11],
            gid->raw[12], gid->raw[13],
            gid->raw[14], gid->raw[15]);
}

static int discover_rocev2_gid(struct ibv_context *ctx, uint8_t port_num,
                                const struct in_addr *local_addr,
                                union ibv_gid *gid, int *gid_index)
{
    struct ibv_gid_entry fallback;
    int have_fallback = 0;

    memset(&fallback, 0, sizeof(fallback));

    for (uint32_t i = 0; i < 128; i++) {
        struct ibv_gid_entry entry;

        memset(&entry, 0, sizeof(entry));
        if (ibv_query_gid_ex(ctx, port_num, i, &entry, 0) != 0)
            continue;
        if (entry.gid_type != IBV_GID_TYPE_ROCE_V2)
            continue;
        if (gid_is_zero(&entry.gid))
            continue;

        if (!have_fallback) {
            fallback = entry;
            have_fallback = 1;
        }

        if (local_addr && gid_matches_ipv4(&entry.gid, local_addr)) {
            *gid = entry.gid;
            *gid_index = (int)i;
            return 0;
        }
    }

    if (!local_addr && have_fallback) {
        *gid = fallback.gid;
        *gid_index = (int)fallback.gid_index;
        return 0;
    }

    return ENOENT;
}

/* -------------------------------------------------------------------------
 * Device initialization
 * ---------------------------------------------------------------------- */

int rnet_rdma_init(void)
{
    struct ibv_device **dev_list;
    struct ibv_device  *dev = NULL;
    struct ibv_port_attr port_attr;
    struct ibv_context *ctx = NULL;
    struct ibv_device_attr dev_attr;
    struct in_addr local_addr;
    struct in_addr *local_addrp = NULL;
    int num_devices = 0;
    int ret;

    if (g_rnet.cfg.local_ip && g_rnet.cfg.local_ip[0]) {
        if (inet_pton(AF_INET, g_rnet.cfg.local_ip, &local_addr) != 1) {
            fprintf(stderr, "rnet: invalid local_ip '%s'\n",
                    g_rnet.cfg.local_ip);
            return EINVAL;
        }
        local_addrp = &local_addr;
    }

    dev_list = ibv_get_device_list(&num_devices);
    if (!dev_list || num_devices == 0) {
        fprintf(stderr, "rnet: no RDMA devices found\n");
        if (dev_list)
            ibv_free_device_list(dev_list);
        return ENODEV;
    }

    memset(&dev_attr, 0, sizeof(dev_attr));
    for (int i = 0; i < num_devices; i++) {
        int first_port, last_port;

        if (g_rnet.cfg.dev_name && g_rnet.cfg.dev_name[0] &&
            strcmp(ibv_get_device_name(dev_list[i]),
                   g_rnet.cfg.dev_name) != 0)
            continue;

        ctx = ibv_open_device(dev_list[i]);
        if (!ctx)
            continue;

        if (ibv_query_device(ctx, &dev_attr) != 0) {
            ibv_close_device(ctx);
            ctx = NULL;
            continue;
        }

        first_port = g_rnet.cfg.port_num ? g_rnet.cfg.port_num : 1;
        last_port = g_rnet.cfg.port_num ? g_rnet.cfg.port_num
                                        : dev_attr.phys_port_cnt;

        for (int p = first_port; p <= last_port; p++) {
            memset(&port_attr, 0, sizeof(port_attr));
            if (ibv_query_port(ctx, (uint8_t)p, &port_attr) != 0)
                continue;
            if (port_attr.state != IBV_PORT_ACTIVE)
                continue;

            if (g_rnet.cfg.gid_index == RNET_GID_INDEX_AUTO) {
                ret = discover_rocev2_gid(ctx, (uint8_t)p, local_addrp,
                                          &g_rnet.local_gid,
                                          &g_rnet.gid_index);
                if (ret != 0)
                    continue;
            }

            dev = dev_list[i];
            g_rnet.ibv_ctx = ctx;
            g_rnet.port_num = (uint8_t)p;
            g_rnet.local_lid = port_attr.lid;
            g_rnet.active_mtu = port_attr.active_mtu;
            break;
        }

        if (g_rnet.ibv_ctx)
            break;

        ibv_close_device(ctx);
        ctx = NULL;
    }

    if (!g_rnet.ibv_ctx) {
        if (g_rnet.cfg.dev_name && g_rnet.cfg.dev_name[0])
            fprintf(stderr, "rnet: no usable active port on device '%s'\n",
                    g_rnet.cfg.dev_name);
        else
            fprintf(stderr, "rnet: no usable active RDMA port found\n");
        ibv_free_device_list(dev_list);
        return ENODEV;
    }

    fprintf(stderr, "rnet: using device %s port %u\n",
            ibv_get_device_name(dev), g_rnet.port_num);
    ibv_free_device_list(dev_list);

    /* Allocate Protection Domain */
    g_rnet.pd = ibv_alloc_pd(g_rnet.ibv_ctx);
    if (!g_rnet.pd) {
        fprintf(stderr, "rnet: ibv_alloc_pd failed\n");
        ibv_close_device(g_rnet.ibv_ctx);
        g_rnet.ibv_ctx = NULL;
        return errno ? errno : EIO;
    }

    /* GID / routing mode */
    if (g_rnet.cfg.gid_index == RNET_GID_INDEX_AUTO) {
        print_gid("rnet: auto-selected RoCEv2", g_rnet.gid_index,
                  &g_rnet.local_gid);
    } else if (g_rnet.cfg.gid_index >= 0) {
        g_rnet.gid_index = g_rnet.cfg.gid_index;
        ret = ibv_query_gid(g_rnet.ibv_ctx, g_rnet.port_num,
                            g_rnet.gid_index, &g_rnet.local_gid);
        if (ret) {
            fprintf(stderr, "rnet: ibv_query_gid(%d) failed\n",
                    g_rnet.gid_index);
            goto fail_pd;
        }
        print_gid("rnet: using explicit", g_rnet.gid_index,
                  &g_rnet.local_gid);
    } else {
        /* InfiniBand mode */
        g_rnet.gid_index = RNET_GID_INDEX_IB;
        memset(&g_rnet.local_gid, 0, sizeof(g_rnet.local_gid));
    }

    /* Create shared Completion Queue */
    g_rnet.cq = ibv_create_cq(g_rnet.ibv_ctx, RNET_CQ_DEPTH,
                               NULL, NULL, 0);
    if (!g_rnet.cq) {
        fprintf(stderr, "rnet: ibv_create_cq failed\n");
        ret = errno ? errno : EIO;
        goto fail_pd;
    }

    /* Initialize send pool */
    ret = rnet_send_pool_init(&g_rnet.send_pool, g_rnet.pd,
                               g_rnet.cfg.block_size,
                               g_rnet.cfg.send_pool_blocks);
    if (ret) {
        fprintf(stderr, "rnet: send pool init failed: %s\n",
                strerror(ret));
        goto fail_cq;
    }

    return 0;

fail_cq:
    ibv_destroy_cq(g_rnet.cq);
    g_rnet.cq = NULL;
fail_pd:
    ibv_dealloc_pd(g_rnet.pd);
    g_rnet.pd = NULL;
    ibv_close_device(g_rnet.ibv_ctx);
    g_rnet.ibv_ctx = NULL;
    return ret;
}

void rnet_rdma_shutdown(void)
{
    /* Destroy all receive rings */
    for (int i = 0; i < g_rnet.num_recv_rings; i++) {
        rnet_recv_ring_destroy(g_rnet.recv_rings[i]);
        free(g_rnet.recv_rings[i]);
        g_rnet.recv_rings[i] = NULL;
    }
    g_rnet.num_recv_rings = 0;

    rnet_send_pool_destroy(&g_rnet.send_pool);

    if (g_rnet.cq) {
        ibv_destroy_cq(g_rnet.cq);
        g_rnet.cq = NULL;
    }
    if (g_rnet.pd) {
        ibv_dealloc_pd(g_rnet.pd);
        g_rnet.pd = NULL;
    }
    if (g_rnet.ibv_ctx) {
        ibv_close_device(g_rnet.ibv_ctx);
        g_rnet.ibv_ctx = NULL;
    }
}

/* -------------------------------------------------------------------------
 * QP creation and state transitions
 * ---------------------------------------------------------------------- */

int rnet_create_qp(struct rnet_conn *conn)
{
    struct ibv_qp_init_attr init_attr;
    struct ibv_qp_attr      attr;
    int ret;

    memset(&init_attr, 0, sizeof(init_attr));
    init_attr.send_cq       = g_rnet.cq;
    init_attr.recv_cq       = g_rnet.cq;
    init_attr.cap.max_send_wr    = g_rnet.cfg.send_queue_depth;
    init_attr.cap.max_recv_wr    = g_rnet.cfg.recv_queue_depth;
    init_attr.cap.max_send_sge   = 1;
    init_attr.cap.max_recv_sge   = 1;
    init_attr.cap.max_inline_data = RNET_MAX_INLINE;
    init_attr.qp_type       = IBV_QPT_RC;
    init_attr.sq_sig_all    = 0;  /* selective signaling */

    conn->qp = ibv_create_qp(g_rnet.pd, &init_attr);
    if (!conn->qp) {
        fprintf(stderr, "rnet: ibv_create_qp failed for %s: %s\n",
                conn->peer_ip, strerror(errno));
        return errno ? errno : EIO;
    }

    conn->local_qpn = conn->qp->qp_num;

    /* Generate a random local PSN */
    conn->local_psn = (uint32_t)(rand() & 0xFFFFFF);
    conn->sig_counter = 0;

    /* Transition RESET → INIT */
    memset(&attr, 0, sizeof(attr));
    attr.qp_state        = IBV_QPS_INIT;
    attr.pkey_index      = 0;
    attr.port_num        = g_rnet.port_num;
    attr.qp_access_flags = IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_READ;

    ret = ibv_modify_qp(conn->qp, &attr,
                        IBV_QP_STATE      |
                        IBV_QP_PKEY_INDEX |
                        IBV_QP_PORT       |
                        IBV_QP_ACCESS_FLAGS);
    if (ret) {
        fprintf(stderr, "rnet: RESET→INIT failed for %s: %s\n",
                conn->peer_ip, strerror(ret));
        ibv_destroy_qp(conn->qp);
        conn->qp = NULL;
        return ret;
    }

    return 0;
}

int rnet_connect_qp(struct rnet_conn *conn)
{
    struct ibv_qp_attr attr;
    int ret;

    /* INIT → RTR */
    memset(&attr, 0, sizeof(attr));
    attr.qp_state           = IBV_QPS_RTR;
    attr.path_mtu           = g_rnet.active_mtu;
    attr.dest_qp_num        = conn->remote_qpn;
    attr.rq_psn             = conn->remote_psn;
    attr.max_dest_rd_atomic = 1;
    attr.min_rnr_timer      = 12;  /* ~4 ms delay for first RNR, scaled */

    if (conn->use_gid) {
        attr.ah_attr.is_global         = 1;
        attr.ah_attr.grh.dgid          = conn->remote_gid;
        attr.ah_attr.grh.sgid_index    = (uint8_t)g_rnet.gid_index;
        attr.ah_attr.grh.hop_limit     = 64;
        attr.ah_attr.grh.traffic_class = 0;
        attr.ah_attr.grh.flow_label    = 0;
        attr.ah_attr.dlid              = 0;
    } else {
        attr.ah_attr.is_global = 0;
        attr.ah_attr.dlid      = conn->remote_lid;
    }
    attr.ah_attr.sl           = 0;
    attr.ah_attr.src_path_bits = 0;
    attr.ah_attr.port_num     = g_rnet.port_num;

    ret = ibv_modify_qp(conn->qp, &attr,
                        IBV_QP_STATE              |
                        IBV_QP_AV                 |
                        IBV_QP_PATH_MTU           |
                        IBV_QP_DEST_QPN           |
                        IBV_QP_RQ_PSN             |
                        IBV_QP_MAX_DEST_RD_ATOMIC |
                        IBV_QP_MIN_RNR_TIMER);
    if (ret) {
        fprintf(stderr, "rnet: INIT→RTR failed for %s: %s\n",
                conn->peer_ip, strerror(ret));
        return ret;
    }

    /* RTR → RTS */
    memset(&attr, 0, sizeof(attr));
    attr.qp_state      = IBV_QPS_RTS;
    attr.timeout       = 14;    /* ~67 ms */
    attr.retry_cnt     = 7;
    attr.rnr_retry     = 7;    /* infinite RNR retry for shuffle */
    attr.sq_psn        = conn->local_psn;
    attr.max_rd_atomic = 1;

    ret = ibv_modify_qp(conn->qp, &attr,
                        IBV_QP_STATE       |
                        IBV_QP_TIMEOUT     |
                        IBV_QP_RETRY_CNT   |
                        IBV_QP_RNR_RETRY   |
                        IBV_QP_SQ_PSN      |
                        IBV_QP_MAX_QP_RD_ATOMIC);
    if (ret) {
        fprintf(stderr, "rnet: RTR→RTS failed for %s: %s\n",
                conn->peer_ip, strerror(ret));
        return ret;
    }

    return 0;
}

void rnet_destroy_qp(struct rnet_conn *conn)
{
    if (conn->qp) {
        ibv_destroy_qp(conn->qp);
        conn->qp = NULL;
    }
}

/* -------------------------------------------------------------------------
 * RDMA_WRITE_WITH_IMM — data path
 * ---------------------------------------------------------------------- */

int rnet_post_write_imm(struct rnet_conn *conn,
                         void *local_buf, uint32_t len, uint32_t lkey,
                         uint64_t remote_addr, uint32_t rkey,
                         uint32_t imm_data, uint64_t wr_id,
                         unsigned int send_flags)
{
    struct ibv_sge     sge;
    struct ibv_send_wr wr, *bad_wr;

    (void)conn;

    memset(&sge, 0, sizeof(sge));
    sge.addr   = (uint64_t)(uintptr_t)local_buf;
    sge.length = len;
    sge.lkey   = lkey;

    memset(&wr, 0, sizeof(wr));
    wr.wr_id              = wr_id;  /* task sequence number */
    wr.sg_list            = &sge;
    wr.num_sge            = 1;
    wr.opcode             = IBV_WR_RDMA_WRITE_WITH_IMM;
    wr.imm_data           = htonl(imm_data);
    wr.wr.rdma.remote_addr = remote_addr;
    wr.wr.rdma.rkey       = rkey;
    wr.next               = NULL;
    wr.send_flags         = send_flags;

    return ibv_post_send(conn->qp, &wr, &bad_wr);
}

/* -------------------------------------------------------------------------
 * RDMA SEND — credit return (control path)
 * ---------------------------------------------------------------------- */

int rnet_post_send_credit(struct rnet_conn *conn,
                           uint32_t slot_id, uint32_t conn_epoch)
{
    struct ibv_sge     sge;
    struct ibv_send_wr wr, *bad_wr;

    /* Use SEND_WITH_IMM so the initiator receives the returned slot and
     * connection epoch without needing a data buffer. */

    memset(&sge, 0, sizeof(sge));
    sge.addr   = 0;
    sge.length = 0;
    sge.lkey   = 0;

    memset(&wr, 0, sizeof(wr));
    wr.wr_id      = (uint64_t)slot_id;
    wr.sg_list    = &sge;
    wr.num_sge    = 1;
    wr.opcode     = IBV_WR_SEND_WITH_IMM;
    wr.imm_data   = htonl(rnet_imm_encode(conn_epoch, slot_id));
    wr.send_flags = IBV_SEND_SIGNALED | IBV_SEND_INLINE;
    wr.next       = NULL;

    return ibv_post_send(conn->qp, &wr, &bad_wr);
}
