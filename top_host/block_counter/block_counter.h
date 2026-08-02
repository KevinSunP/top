#ifndef BLOCK_COUNTER_H
#define BLOCK_COUNTER_H

#include <stdint.h>

struct block_counter_send {
    int next_bid;
};

typedef struct block_counter_send block_counter_send_t;

struct block_counter_recv {
    uint64_t state;
};

typedef struct block_counter_recv block_counter_recv_t;

/*
 * Sender-side monotonic block-id generator.
 *
 * Typical write-side flow:
 *   block_counter_send_init(&ctr);
 *   bid = block_counter_send_next(&ctr);   // 0, 1, 2, ...
 *   ...
 *   block_counter_send_reset(&ctr);        // optional reuse
 */
void block_counter_send_init(block_counter_send_t *counter);

int block_counter_send_next(block_counter_send_t *counter);

void block_counter_send_reset(block_counter_send_t *counter);

void block_counter_send_destroy(block_counter_send_t *counter);

/*
 * Receiver-side completion tracker.
 *
 * Register each received block once with block_counter_recv_register().
 * When the FIN block arrives, call block_counter_recv_set(counter, fin_bid)
 * before registering that same block. The register call that makes
 * finished == (fin_bid + 1) returns 1 exactly once.
 *
 * The API is intentionally null-safe:
 *   - *_init/reset/destroy/set ignore NULL.
 *   - block_counter_recv_register(NULL) returns 0.
 */
void block_counter_recv_init(block_counter_recv_t *counter);

int block_counter_recv_register(block_counter_recv_t *counter);

void block_counter_recv_set(block_counter_recv_t *counter, int bid);

void block_counter_recv_reset(block_counter_recv_t *counter);

void block_counter_recv_destroy(block_counter_recv_t *counter);

#endif  // BLOCK_COUNTER_H
