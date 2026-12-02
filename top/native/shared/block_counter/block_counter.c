#include <stdio.h>
#include <stdint.h>

#include <block_counter/block_counter.h>

static uint64_t block_counter_recv_pack(int total_bid, int finished_bid) {
    return ((uint64_t)(uint32_t)total_bid << 32) | (uint32_t)finished_bid;
}

static int block_counter_recv_total(uint64_t state) {
    return (int)(uint32_t)(state >> 32);
}

static int block_counter_recv_finished(uint64_t state) {
    return (int)(uint32_t)state;
}

void block_counter_send_init(block_counter_send_t *counter) {
    if(counter == NULL) {
        return;
    }

    __atomic_store_n(&(counter->next_bid), 0, __ATOMIC_SEQ_CST);
}

int block_counter_send_next(block_counter_send_t *counter) {
    if(counter == NULL) {
        return -1;
    }

    return __atomic_fetch_add(&(counter->next_bid), 1, __ATOMIC_SEQ_CST);
}

void block_counter_send_reset(block_counter_send_t *counter) {
    if(counter == NULL) {
        return;
    }

    __atomic_store_n(&(counter->next_bid), 0, __ATOMIC_SEQ_CST);
}

void block_counter_send_destroy(block_counter_send_t *counter) {
    (void)counter;
}

void block_counter_recv_init(block_counter_recv_t *counter) {
    if(counter == NULL) {
        return;
    }

    __atomic_store_n(&(counter->state), block_counter_recv_pack(0, 0), __ATOMIC_SEQ_CST);
}

int block_counter_recv_register(block_counter_recv_t *counter) {
    uint64_t old_state;
    uint64_t new_state;
    int total_bid;
    int finished_bid;

    if(counter == NULL) {
        return 0;
    }

    for(;;) {
        old_state = __atomic_load_n(&(counter->state), __ATOMIC_SEQ_CST);
        total_bid = block_counter_recv_total(old_state);
        finished_bid = block_counter_recv_finished(old_state) + 1;
        new_state = block_counter_recv_pack(total_bid, finished_bid);

        if(__atomic_compare_exchange_n(&(counter->state), &old_state, new_state, 0,
            __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) {
            if(total_bid == 0) {
                return 0;
            }

            if(total_bid == finished_bid) {
                return 1;
            }

            return 0;
        }
    }
}

void block_counter_recv_set(block_counter_recv_t *counter, int bid) {
    uint64_t old_state;
    uint64_t new_state;
    int prev_total_bid;
    int finished_bid;
    int total_bid;

    if(counter == NULL || bid < 0) {
        return;
    }

    total_bid = bid + 1;

    for(;;) {
        old_state = __atomic_load_n(&(counter->state), __ATOMIC_SEQ_CST);
        prev_total_bid = block_counter_recv_total(old_state);
        finished_bid = block_counter_recv_finished(old_state);

        if(prev_total_bid != 0) {
            fprintf(stderr, "block_counter_recv total already set! prev %d input %d\n",
                prev_total_bid, bid);
            return;
        }

        new_state = block_counter_recv_pack(total_bid, finished_bid);

        if(__atomic_compare_exchange_n(&(counter->state), &old_state, new_state, 0,
            __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) {
            return;
        }
    }
}

void block_counter_recv_reset(block_counter_recv_t *counter) {
    if(counter == NULL) {
        return;
    }

    __atomic_store_n(&(counter->state), block_counter_recv_pack(0, 0), __ATOMIC_SEQ_CST);
}

void block_counter_recv_destroy(block_counter_recv_t *counter) {
    (void)counter;
}
