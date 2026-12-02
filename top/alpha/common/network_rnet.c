#include "transport.h"
#include "rnet/rnet.h"
#include <limits.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

struct ta_network {
    const ta_config *cfg;
    int barrier;
    bool sink;
    ta_receive_fn fn;
    void *arg;
    atomic_bool failed;
};
static ta_network *receiver_instance;
static void received(int mid, int rid, int bid, const void *payload, size_t length, uint32_t flags,
                     const char *src) {
    (void)rid;
    (void)flags;
    (void)src;
    ta_network *n = receiver_instance;
    if (!n || length < sizeof(ta_message))
        ta_die("Invalid RNET payload");
    ta_message m;
    memcpy(&m, payload, sizeof(m));
    ta_message_check(n->cfg, &m);
    if (length != sizeof(m) + m.count * sizeof(kv_pair_t) || mid != (int)m.lane ||
        bid != (int)m.sequence)
        ta_die("RNET identity/length mismatch");
    n->fn(&m, (const kv_pair_t *)((const char *)payload + sizeof(m)), n->arg);
}
static void completed(int status, void *arg) {
    ta_network *n = arg;
    if (status)
        atomic_store(&n->failed, true);
}
ta_network *ta_network_open(const ta_config *c, bool sink, ta_receive_fn fn, void *arg) {
    ta_network *n = calloc(1, sizeof(*n));
    if (!n)
        ta_die("Network allocation failed");
    n->cfg = c;
    n->sink = sink;
    n->fn = fn;
    n->arg = arg;
    struct rnet_config rc = c->top.rnet;
    rc.detailed_observation = 1;
    rc.disable_monitoring = 0;
    rc.monitor_payload_prefix_bytes = sizeof(ta_message);
    rc.node_id = sink ? 1 : 0;
    rc.local_ip = c->bind;
    rc.dev_name = *c->device ? c->device : NULL;
    rc.port_num = 1;
    rc.oob_listen_port = (uint16_t)c->port;
    rc.gid_index = c->gid;
    rc.block_size = c->block_bytes + sizeof(ta_message) + rnet_transfer_overhead_bytes();
    rc.send_pool_blocks = c->send_blocks;
    rc.initial_credits = c->credits;
    rc.rnet_thread_cpu = c->rnet_cpu;
    rc.rate_limit_bytes_per_sec = 0;
    if (rnet_init(&rc) || rnet_register_peer(c->peer, (uint16_t)c->port))
        ta_die("RNET initialization failed");
    if (sink) {
        receiver_instance = n;
        rnet_set_recv_callback(received);
    }
    if (rnet_start())
        ta_die("RNET start failed");
    n->barrier = sink ? ta_socket_listen(c->bind, c->port + 2)
                      : ta_socket_connect(c->peer, c->port + 2, 30 * TA_NS);
    return n;
}
int ta_network_send(ta_network *n, const ta_message *m, const kv_pair_t *data) {
    if (atomic_load(&n->failed))
        ta_die("RNET completion failed");
    if (m->sequence > INT_MAX)
        ta_die("RNET sequence limit exceeded");
    size_t bytes = sizeof(*m) + m->count * sizeof(kv_pair_t);
    char *payload = malloc(bytes);
    if (!payload)
        ta_die("Output allocation failed");
    memcpy(payload, m, sizeof(*m));
    if (m->count)
        memcpy(payload + sizeof(*m), data, bytes - sizeof(*m));
    int ret =
        rnet_push(n->cfg->peer, (int)m->lane, 0, (int)m->sequence, payload, bytes, 0, completed, n);
    free(payload);
    return ret;
}
ta_network_sample ta_network_snapshot(ta_network *n) {
    if (atomic_load(&n->failed))
        ta_die("RNET completion failed");
    struct rnet_observation o;
    if (rnet_observation_snapshot(&o))
        ta_die("RNET observation failed");
    return (ta_network_sample){.posted = o.posted_payload_bytes,
                               .completed = o.completed_payload_bytes,
                               .transfer_posted = o.posted_transfer_bytes,
                               .transfer_completed = o.completed_transfer_bytes,
                               .pending = o.pending_payload_bytes,
                               .pending_blocks = o.pending_blocks,
                               .busy_ns = o.busy_ns,
                               .backlogged_ns = o.backlogged_ns,
                               .limiter_wait_ns = rnet_get_rate_limit_wait_ns(),
                               .applied_rate = o.applied_rate_bytes_per_sec,
                               .applied_ns = o.applied_rate_ns,
                               .occupancy = rnet_get_send_pool_occupancy()};
}
void ta_network_rate(ta_network *n, uint64_t rate) {
    (void)n;
    if (rnet_set_rate_limit(rate))
        ta_die("RNET rate update failed");
}
void ta_network_close(ta_network *n) {
    /* The sender reaches this barrier after the END credit returns. */
    char token = 1;
    if (n->sink) {
        ta_read_all(n->barrier, &token, 1);
        ta_write_all(n->barrier, &token, 1);
    } else {
        ta_write_all(n->barrier, &token, 1);
        ta_read_all(n->barrier, &token, 1);
    }
    rnet_shutdown();
    close(n->barrier);
    receiver_instance = NULL;
    free(n);
}
