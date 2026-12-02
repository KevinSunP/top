#include "transport.h"
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

typedef struct {
    ta_message message;
    char *data;
} queued;
struct ta_network {
    const ta_config *cfg;
    int fd;
    bool sink, stop, inflight;
    ta_receive_fn fn;
    void *arg;
    pthread_t thread;
    pthread_mutex_t lock;
    queued *queue;
    unsigned head, count;
    ta_pacer pacer;
    ta_network_sample sample;
    uint64_t observed_ns;
};
static void account(ta_network *n, uint64_t now) {
    uint64_t dt = now - n->observed_ns;
    if (n->count)
        n->sample.busy_ns += dt;
    if (n->count > (unsigned)n->inflight)
        n->sample.backlogged_ns += dt;
    n->observed_ns = now;
}
static void *sender(void *arg) {
    ta_network *n = arg;
    for (;;) {
        pthread_mutex_lock(&n->lock);
        account(n, ta_now());
        if (!n->count) {
            bool stop = n->stop;
            pthread_mutex_unlock(&n->lock);
            if (stop)
                break;
            ta_sleep(50000);
            continue;
        }
        queued *q = &n->queue[n->head];
        size_t payload = q->message.count * sizeof(kv_pair_t),
               transfer = payload + sizeof(ta_message) + 40;
        uint64_t wait = n->pacer.rate ? ta_pacer_wait(&n->pacer, transfer, ta_now()) : 0;
        if (wait) {
            pthread_mutex_unlock(&n->lock);
            uint64_t start = ta_now();
            ta_sleep(wait < 1000000 ? wait : 1000000);
            pthread_mutex_lock(&n->lock);
            n->sample.limiter_wait_ns += ta_now() - start;
            pthread_mutex_unlock(&n->lock);
            continue;
        }
        n->inflight = true;
        n->sample.posted += payload;
        n->sample.transfer_posted += transfer;
        pthread_mutex_unlock(&n->lock);
        ta_write_all(n->fd, &q->message, sizeof(q->message));
        ta_write_all(n->fd, q->data, payload);
        ta_message ack;
        ta_read_all(n->fd, &ack, sizeof(ack));
        ta_message_check(n->cfg, &ack);
        if (ack.type != TA_FREE || ack.sequence != q->message.sequence ||
            ack.lane != q->message.lane)
            ta_die("Invalid sink acknowledgment");
        pthread_mutex_lock(&n->lock);
        account(n, ta_now());
        n->inflight = false;
        n->sample.completed += payload;
        n->sample.transfer_completed += transfer;
        n->sample.pending -= payload;
        n->head = (n->head + 1) % n->cfg->send_blocks;
        --n->count;
        pthread_mutex_unlock(&n->lock);
    }
    return NULL;
}
static void *receiver(void *arg) {
    ta_network *n = arg;
    kv_pair_t *data = malloc(n->cfg->block_bytes);
    if (!data)
        ta_die("Sink allocation failed");
    for (;;) {
        ta_message m;
        ta_read_all(n->fd, &m, sizeof(m));
        ta_message_check(n->cfg, &m);
        ta_read_all(n->fd, data, m.count * sizeof(kv_pair_t));
        n->fn(&m, data, n->arg);
        ta_message ack = m;
        ack.type = TA_FREE;
        ta_write_all(n->fd, &ack, sizeof(ack));
        if (m.type == TA_END)
            break;
    }
    free(data);
    return NULL;
}
ta_network *ta_network_open(const ta_config *c, bool sink, ta_receive_fn fn, void *arg) {
    ta_network *n = calloc(1, sizeof(*n));
    if (!n)
        ta_die("Network allocation failed");
    n->cfg = c;
    n->sink = sink;
    n->fn = fn;
    n->arg = arg;
    pthread_mutex_init(&n->lock, NULL);
    n->observed_ns = ta_now();
    n->fd =
        sink ? ta_socket_listen(c->bind, c->port) : ta_socket_connect(c->peer, c->port, 30 * TA_NS);
    if (!sink) {
        n->queue = calloc(c->send_blocks, sizeof(queued));
        if (!n->queue)
            ta_die("Queue allocation failed");
        for (unsigned i = 0; i < c->send_blocks; i++) {
            n->queue[i].data = malloc(c->block_bytes);
            if (!n->queue[i].data)
                ta_die("Send buffer allocation failed");
        }
        ta_pacer_init(&n->pacer, 0,
                      c->top.rnet.rate_limit_burst_bytes ? c->top.rnet.rate_limit_burst_bytes
                                                         : c->block_bytes + sizeof(ta_message) + 40,
                      ta_now());
    }
    if (pthread_create(&n->thread, NULL, sink ? receiver : sender, n))
        ta_die("Network thread failed");
    return n;
}
int ta_network_send(ta_network *n, const ta_message *m, const kv_pair_t *data) {
    pthread_mutex_lock(&n->lock);
    account(n, ta_now());
    if (n->count == n->cfg->send_blocks) {
        pthread_mutex_unlock(&n->lock);
        return ENOSPC;
    }
    queued *q = &n->queue[(n->head + n->count) % n->cfg->send_blocks];
    q->message = *m;
    if (m->count)
        memcpy(q->data, data, m->count * sizeof(kv_pair_t));
    ++n->count;
    n->sample.pending += m->count * sizeof(kv_pair_t);
    pthread_mutex_unlock(&n->lock);
    return 0;
}
ta_network_sample ta_network_snapshot(ta_network *n) {
    pthread_mutex_lock(&n->lock);
    account(n, ta_now());
    ta_network_sample s = n->sample;
    s.occupancy = (double)n->count / n->cfg->send_blocks;
    s.pending_blocks = n->count;
    pthread_mutex_unlock(&n->lock);
    return s;
}
void ta_network_rate(ta_network *n, uint64_t rate) {
    pthread_mutex_lock(&n->lock);
    uint64_t now = ta_now();
    ta_pacer_rate(&n->pacer, rate, now);
    n->sample.applied_rate = rate;
    n->sample.applied_ns = now;
    pthread_mutex_unlock(&n->lock);
}
void ta_network_close(ta_network *n) {
    pthread_mutex_lock(&n->lock);
    n->stop = true;
    pthread_mutex_unlock(&n->lock);
    pthread_join(n->thread, NULL);
    close(n->fd);
    if (n->queue)
        for (unsigned i = 0; i < n->cfg->send_blocks; i++)
            free(n->queue[i].data);
    free(n->queue);
    pthread_mutex_destroy(&n->lock);
    free(n);
}
