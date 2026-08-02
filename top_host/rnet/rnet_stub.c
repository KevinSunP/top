#include "rnet.h"

#include <errno.h>
#include <stdlib.h>

/*
 * RNET stub for top_host TCP mode.
 *
 * top_host does not use RNET at runtime when transport = tcp.  These stubs
 * satisfy the linker and let host code include rnet.h for the shared
 * struct rnet_config type without pulling in the full RDMA library.
 */

int
rnet_init(const struct rnet_config *config)
{
    (void)config;
    return 0;
}

int
rnet_start(void)
{
    return 0;
}

void
rnet_shutdown(void)
{
}

int
rnet_register_peer(const char *peer_ip, uint16_t peer_oob_port)
{
    (void)peer_ip;
    (void)peer_oob_port;
    return 0;
}

void
rnet_set_recv_callback(rnet_recv_cb_t cb)
{
    (void)cb;
}

int
rnet_push(const char *dst_ip,
          int mid, int rid, int bid,
          const void *payload, size_t payload_len,
          uint32_t flags,
          rnet_push_cb_t cb, void *ctx)
{
    (void)dst_ip;
    (void)mid;
    (void)rid;
    (void)bid;
    (void)payload;
    (void)payload_len;
    (void)flags;
    (void)cb;
    (void)ctx;
    return ENOSYS;
}
