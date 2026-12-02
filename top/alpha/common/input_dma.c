#include "transport.h"
#include "lib_wrappers/cc_common.h"
#include "lib_wrappers/dma_common.h"
#include "lib_wrappers/doca_core_common.h"
#include "lib_wrappers/doca_common.h"
#include <doca_log.h>
#include <doca_mmap.h>
#include <stdlib.h>
#include <string.h>

#define CONTROL_CAP (TA_SLOTS + 16)
typedef struct {
    size_t length;
    unsigned char data[CC_MAX_MSG_SIZE];
} control_message;
struct ta_input {
    const ta_config *cfg;
    bool host, ended;
    cc_state_t cc;
    dma_state_t dma;
    struct doca_dev *dev;
    struct doca_dev_rep *rep;
    struct doca_comch_connection *peer;
    struct doca_mmap *local, *remote;
    char *buffers;
    uint64_t remote_address;
    control_message queue[CONTROL_CAP];
    unsigned head, count, inflight;
    ta_message descriptors[TA_SLOTS], end;
    bool pending[TA_SLOTS], submitted[TA_SLOTS];
};

static int receive(ta_input *io, control_message *m) {
    m->length = sizeof(m->data);
    doca_error_t e = cc_recv_msg(&io->cc, m->data, &m->length, &io->peer);
    if (e == DOCA_ERROR_AGAIN)
        return 0;
    if (e != DOCA_SUCCESS || m->length > sizeof(m->data))
        ta_die("Comch receive: %s", doca_error_get_descr(e));
    return 1;
}
static void send_control(ta_input *io, const void *data, size_t size) {
    uint64_t deadline = ta_now() + 30 * TA_NS;
    /* The caller's message remains live until send completion. Receive events
       encountered while progressing completion go into a bounded queue. */
    doca_error_t e = cc_send_msg(&io->cc, (void *)data, size, &io->peer, (union doca_data){0});
    if (e != DOCA_SUCCESS)
        ta_die("Comch send: %s", doca_error_get_descr(e));
    while (__atomic_load_n(&io->cc.inflight_sends, __ATOMIC_SEQ_CST)) {
        control_message m;
        if (receive(io, &m)) {
            if (io->count == CONTROL_CAP)
                ta_die("Comch control queue overflow");
            io->queue[(io->head + io->count++) % CONTROL_CAP] = m;
        }
        if (ta_now() > deadline || atomic_load(&ta_stopped))
            ta_die("Comch send timed out");
    }
}
static int next_control(ta_input *io, control_message *m) {
    if (io->count) {
        *m = io->queue[io->head];
        io->head = (io->head + 1) % CONTROL_CAP;
        --io->count;
        return 1;
    }
    return receive(io, m);
}
ta_input *ta_input_open(const ta_config *c, bool host) {
    ta_input *io = calloc(1, sizeof(*io));
    if (!io)
        ta_die("DMA context allocation failed");
    io->cfg = c;
    io->host = host;
    size_t bytes = (size_t)c->slots * c->block_bytes;
    if (posix_memalign((void **)&io->buffers, 4096, bytes))
        ta_die("DMA buffer allocation failed");
    doca_log_backend_create_standard();
    doca_error_t status;
    if (host) {
        status = open_doca_device_with_pci(c->dma_dev, NULL, &io->dma.dev);
        if (status != DOCA_SUCCESS)
            ta_die("Host memory device %s: %s", c->dma_dev, doca_error_get_descr(status));
    } else {
        status = dma_init(&io->dma);
        if (status == DOCA_SUCCESS)
            status = dma_open_device(&io->dma, c->dma_dev);
        if (status != DOCA_SUCCESS)
            ta_die("DMA device %s: %s", c->dma_dev, doca_error_get_descr(status));
        if (c->block_bytes > io->dma.max_buf_size)
            ta_die("Block exceeds DMA hardware limit");
    }
    uint32_t permissions = DOCA_ACCESS_FLAG_LOCAL_READ_WRITE;
    if (host)
        permissions |= DOCA_ACCESS_FLAG_PCI_READ_WRITE;
    if (core_mmap_create_by_addr(io->buffers, bytes, io->dma.dev, permissions, &io->local) !=
        DOCA_SUCCESS)
        ta_die("DMA map failed");
    if (host) {
        uint64_t connect_deadline = ta_now() + 30 * TA_NS;
        for (;;) {
            status = cc_init(&io->cc, &io->dev, c->cc_dev, c->server);
            if (status == DOCA_SUCCESS)
                status = cc_client_connect(&io->cc, &io->peer);
            if (status == DOCA_SUCCESS)
                break;
            cc_destroy(&io->cc, io->peer);
            io->peer = NULL;
            io->dev = NULL;
            if (ta_now() > connect_deadline || atomic_load(&ta_stopped))
                ta_die("Comch connect: %s", doca_error_get_descr(status));
            ta_sleep(200000000);
        }
        const void *exported;
        size_t length;
        if (doca_mmap_export_pci(io->local, io->dma.dev, &exported, &length) != DOCA_SUCCESS ||
            length + sizeof(ta_message) > CC_MAX_MSG_SIZE)
            ta_die("DMA export failed");
        control_message raw = {0};
        ta_message m = ta_msg(c, TA_HELLO);
        m.address = (uint64_t)(uintptr_t)io->buffers;
        m.bytes = (unsigned)length;
        memcpy(raw.data, &m, sizeof(m));
        memcpy(raw.data + sizeof(m), exported, length);
        send_control(io, raw.data, sizeof(m) + length);
    } else {
        if (cc_init_with_rep(&io->cc, &io->dev, &io->rep, c->cc_dev, c->cc_rep, c->server) !=
                DOCA_SUCCESS ||
            cc_server_listen(&io->cc, &io->peer) != DOCA_SUCCESS)
            ta_die("Comch listen failed");
        control_message raw;
        uint64_t deadline = ta_now() + 30 * TA_NS;
        while (!next_control(io, &raw)) {
            if (ta_now() > deadline)
                ta_die("DMA export timed out");
            ta_sleep(10000);
        }
        ta_message m;
        if (raw.length < sizeof(m))
            ta_die("Short DMA export");
        memcpy(&m, raw.data, sizeof(m));
        ta_message_check(c, &m);
        if (m.type != TA_HELLO || m.bytes != raw.length - sizeof(m))
            ta_die("Invalid DMA export");
        if (doca_mmap_create_from_export(NULL, raw.data + sizeof(m), m.bytes, io->dma.dev,
                                         &io->remote) != DOCA_SUCCESS)
            ta_die("DMA import failed");
        io->remote_address = m.address;
    }
    return io;
}
kv_pair_t *ta_input_buffer(ta_input *io, unsigned slot) {
    if (slot >= io->cfg->slots)
        ta_die("Invalid DMA slot");
    return (void *)(io->buffers + (size_t)slot * io->cfg->block_bytes);
}
int ta_input_poll(ta_input *io, ta_message *m) {
    if (!io->host) {
        doca_error_t result;
        union doca_data data;
        doca_error_t e = dma_grab_completion(&io->dma, &result, &data);
        if (e == DOCA_SUCCESS) {
            unsigned slot = (unsigned)data.u64;
            if (result != DOCA_SUCCESS || slot >= io->cfg->slots || !io->submitted[slot])
                ta_die("DMA completion failed");
            io->submitted[slot] = io->pending[slot] = false;
            --io->inflight;
            *m = io->descriptors[slot];
            return 1;
        }
        if (e != DOCA_SUCCESS && e != DOCA_ERROR_AGAIN)
            ta_die("DMA poll failed");
        for (unsigned s = 0; s < io->cfg->slots; s++)
            if (io->pending[s] && !io->submitted[s]) {
                ta_message *d = &io->descriptors[s];
                e = dma_submit_task(
                    &io->dma,
                    (void *)(uintptr_t)(io->remote_address + (uint64_t)s * io->cfg->block_bytes),
                    ta_input_buffer(io, s), d->count * sizeof(kv_pair_t), io->remote, io->local,
                    (union doca_data){.u64 = s});
                if (e == DOCA_SUCCESS) {
                    io->submitted[s] = true;
                    ++io->inflight;
                } else if (e != DOCA_ERROR_NO_MEMORY && e != DOCA_ERROR_AGAIN)
                    ta_die("DMA submit: %s", doca_error_get_descr(e));
            }
        if (io->ended && !io->inflight) {
            bool pending = false;
            for (unsigned s = 0; s < io->cfg->slots; s++)
                pending |= io->pending[s];
            if (!pending) {
                io->ended = false;
                *m = io->end;
                return 1;
            }
        }
    }
    control_message raw;
    if (!next_control(io, &raw))
        return 0;
    if (raw.length != sizeof(*m))
        ta_die("Wrong control message size");
    memcpy(m, raw.data, sizeof(*m));
    ta_message_check(io->cfg, m);
    if (!io->host && m->type == TA_BLOCK) {
        if (io->pending[m->slot] || !m->count)
            ta_die("DMA slot reused before completion");
        io->descriptors[m->slot] = *m;
        io->pending[m->slot] = true;
        return 0;
    }
    if (!io->host && m->type == TA_END) {
        io->end = *m;
        io->ended = true;
        return 0;
    }
    return 1;
}
void ta_input_send(ta_input *io, const ta_message *m) { send_control(io, m, sizeof(*m)); }
void ta_input_close(ta_input *io) {
    if (io->inflight)
        ta_die("Closing input with DMA in flight");
    cc_destroy(&io->cc, io->peer);
    if (io->remote)
        doca_mmap_destroy(io->remote);
    doca_mmap_destroy(io->local);
    dma_destroy(&io->dma);
    free(io->buffers);
    free(io);
}
