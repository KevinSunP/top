#include "transport.h"
#include <stdlib.h>
#include <unistd.h>

struct ta_input {
    const ta_config *cfg;
    int fd;
    bool host;
    char *buffers;
};
ta_input *ta_input_open(const ta_config *c, bool host) {
    ta_input *io = calloc(1, sizeof(*io));
    if (!io)
        ta_die("Allocation failed");
    io->cfg = c;
    io->host = host;
    io->buffers = malloc((size_t)c->slots * c->block_bytes);
    if (!io->buffers)
        ta_die("Input buffers allocation failed");
    io->fd = host ? ta_socket_connect(c->input_address, c->input_port, 30 * TA_NS)
                  : ta_socket_listen(c->input_address, c->input_port);
    return io;
}
kv_pair_t *ta_input_buffer(ta_input *io, unsigned slot) {
    if (slot >= io->cfg->slots)
        ta_die("Invalid input slot");
    return (void *)(io->buffers + (size_t)slot * io->cfg->block_bytes);
}
int ta_input_poll(ta_input *io, ta_message *m) {
    if (!ta_readable(io->fd))
        return 0;
    ta_read_all(io->fd, m, sizeof(*m));
    ta_message_check(io->cfg, m);
    if (m->type == TA_BLOCK)
        ta_read_all(io->fd, ta_input_buffer(io, m->slot), m->count * sizeof(kv_pair_t));
    return 1;
}
void ta_input_send(ta_input *io, const ta_message *m) {
    ta_write_all(io->fd, m, sizeof(*m));
    if (m->type == TA_BLOCK)
        ta_write_all(io->fd, ta_input_buffer(io, m->slot), m->count * sizeof(kv_pair_t));
}
void ta_input_close(ta_input *io) {
    close(io->fd);
    free(io->buffers);
    free(io);
}
