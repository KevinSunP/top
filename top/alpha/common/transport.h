#ifndef TA_TRANSPORT_H
#define TA_TRANSPORT_H
#include "alpha.h"

enum ta_message_type { TA_HELLO = 1, TA_READY, TA_BLOCK, TA_FREE, TA_END, TA_DONE, TA_WARMUP };
typedef struct {
    uint32_t magic, version, type, slot;
    uint32_t count, lane, phase, bytes;
    uint64_t run_id, sequence, start_ns, address;
    uint64_t release_elapsed_ns;
} ta_message;
typedef struct ta_input ta_input;
ta_input *ta_input_open(const ta_config *cfg, bool host);
kv_pair_t *ta_input_buffer(ta_input *io, unsigned slot);
int ta_input_poll(ta_input *io, ta_message *message);
void ta_input_send(ta_input *io, const ta_message *message);
void ta_input_close(ta_input *io);

typedef struct ta_network ta_network;
typedef void (*ta_receive_fn)(const ta_message *, const kv_pair_t *, void *);
ta_network *ta_network_open(const ta_config *cfg, bool sink, ta_receive_fn fn, void *arg);
int ta_network_send(ta_network *n, const ta_message *m, const kv_pair_t *data);
ta_network_sample ta_network_snapshot(ta_network *n);
void ta_network_rate(ta_network *n, uint64_t rate);
void ta_network_close(ta_network *n);
int ta_socket_connect(const char *address, unsigned port, uint64_t timeout_ns);
int ta_socket_listen(const char *address, unsigned port);
void ta_read_all(int fd, void *buf, size_t bytes);
void ta_write_all(int fd, const void *buf, size_t bytes);
bool ta_readable(int fd);
ta_message ta_msg(const ta_config *c, unsigned type);
void ta_message_check(const ta_config *c, const ta_message *m);
#endif
