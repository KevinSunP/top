#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>

#include "spill_forward.h"
#include "../kv_pair/kv_pair.h"

static void fail(const char *message)
{
    fprintf(stderr, "%s\n", message);
    exit(1);
}

static void check(int condition, const char *message)
{
    if(!condition) {
        fail(message);
    }
}

struct start_gate {
    pthread_mutex_t lock;
    pthread_cond_t cv;
    int ready;
    int go;
    int expected;
};

static void start_gate_init(struct start_gate *gate, int expected)
{
    memset(gate, 0, sizeof(*gate));
    gate->expected = expected;
    check(pthread_mutex_init(&gate->lock, NULL) == 0, "gate mutex init failed");
    check(pthread_cond_init(&gate->cv, NULL) == 0, "gate cond init failed");
}

static void start_gate_wait(struct start_gate *gate)
{
    pthread_mutex_lock(&gate->lock);
    gate->ready++;
    if(gate->ready == gate->expected) {
        pthread_cond_broadcast(&gate->cv);
    }
    while(!gate->go) {
        pthread_cond_wait(&gate->cv, &gate->lock);
    }
    pthread_mutex_unlock(&gate->lock);
}

static void start_gate_release(struct start_gate *gate)
{
    pthread_mutex_lock(&gate->lock);
    while(gate->ready < gate->expected) {
        pthread_cond_wait(&gate->cv, &gate->lock);
    }
    gate->go = 1;
    pthread_cond_broadcast(&gate->cv);
    pthread_mutex_unlock(&gate->lock);
}

static void start_gate_destroy(struct start_gate *gate)
{
    pthread_cond_destroy(&gate->cv);
    pthread_mutex_destroy(&gate->lock);
}

struct fill_thread_arg {
    spill_forward_t *spill_forward;
    struct start_gate *gate;
    spill_forward_block_t **returned;
    int returned_count;
    int tid;
};

static void *fill_thread_main(void *opaque)
{
    enum { INSERTS_PER_THREAD = 25 };
    struct fill_thread_arg *arg = (struct fill_thread_arg *)opaque;
    int i;

    start_gate_wait(arg->gate);
    for(i = 0; i < INSERTS_PER_THREAD; ++i) {
        kv_pair_t pair;
        spill_forward_block_t *returned;

        pair.key = arg->tid * INSERTS_PER_THREAD + i;
        pair.val = pair.key + 1000;
        returned = spill_forward_fill(arg->spill_forward, 0, 0, &pair, sizeof(pair));
        if(returned != NULL) {
            arg->returned[arg->returned_count++] = returned;
        }
    }

    return NULL;
}

static void test_invalid_args(void)
{
    block_counter_send_t counters[1];
    spill_forward_t *spill_forward;
    char payload[8] = {0};

    block_counter_send_init(&counters[0]);

    check(spill_forward_create(1, 0, 1, sizeof(spill_forward_block_t) + 8, counters) == NULL,
        "create should reject zero mappers");
    check(spill_forward_create(1, 1, 1, sizeof(struct block_metadata_t), counters) == NULL,
        "create should reject undersized blocks");

    spill_forward = spill_forward_create(1, 1, 1, sizeof(spill_forward_block_t) + 8, counters);
    check(spill_forward != NULL, "invalid-args create failed");

    check(spill_forward_fill(spill_forward, -1, 0, payload, 1) == NULL,
        "fill should reject negative mapper id");
    check(spill_forward_fill(spill_forward, 0, 0, NULL, 1) == NULL,
        "fill should reject NULL buffer");
    check(spill_forward_fill(spill_forward, 0, 0, payload, 0) == NULL,
        "fill should reject zero-length buffer");
    check(spill_forward_fill(spill_forward, 0, 0, payload, sizeof(payload) + 1) == NULL,
        "fill should reject oversize buffer");
    check(spill_forward_flush(spill_forward, 0, 1) == NULL,
        "flush should reject invalid reducer id");

    spill_forward_destroy(spill_forward);
}

static void test_concurrent_same_slot(void)
{
    enum { THREADS = 4, INSERTS_PER_THREAD = 25, TOTAL_INSERTS = THREADS * INSERTS_PER_THREAD };
    block_counter_send_t counters[1];
    spill_forward_t *spill_forward;
    pthread_t threads[THREADS];
    struct fill_thread_arg args[THREADS];
    struct start_gate gate;
    spill_forward_block_t *tail_block;
    unsigned char seen[TOTAL_INSERTS];
    unsigned char seen_bid[TOTAL_INSERTS / 2];
    int total_blocks = 0;
    int total_pairs = 0;
    int i;

    memset(seen, 0, sizeof(seen));
    memset(seen_bid, 0, sizeof(seen_bid));
    block_counter_send_init(&counters[0]);

    spill_forward = spill_forward_create(11, 1, 1,
        sizeof(spill_forward_block_t) + 2 * sizeof(kv_pair_t), counters);
    check(spill_forward != NULL, "concurrent create failed");

    start_gate_init(&gate, THREADS);
    for(i = 0; i < THREADS; ++i) {
        args[i].spill_forward = spill_forward;
        args[i].gate = &gate;
        args[i].returned = calloc(INSERTS_PER_THREAD, sizeof(*(args[i].returned)));
        check(args[i].returned != NULL, "returned block array alloc failed");
        args[i].returned_count = 0;
        args[i].tid = i;
        check(pthread_create(&threads[i], NULL, fill_thread_main, &args[i]) == 0,
            "concurrent fill pthread_create failed");
    }

    start_gate_release(&gate);
    for(i = 0; i < THREADS; ++i) {
        check(pthread_join(threads[i], NULL) == 0, "concurrent fill pthread_join failed");
    }
    start_gate_destroy(&gate);

    tail_block = spill_forward_flush(spill_forward, 0, 0);
    check(tail_block != NULL, "concurrent flush should return final block");

    for(i = 0; i < THREADS; ++i) {
        int j;
        for(j = 0; j < args[i].returned_count; ++j) {
            spill_forward_block_t *block = args[i].returned[j];
            kv_pair_t *pairs = (kv_pair_t *)spill_forward_block_data(block);
            int k;

            check(block->meta.sid == 11, "concurrent block sid mismatch");
            check(block->meta.mid == 0 && block->meta.rid == 0,
                "concurrent block routing mismatch");
            check(block->meta.bid >= 0 && block->meta.bid < (TOTAL_INSERTS / 2),
                "concurrent block bid out of range");
            check(!seen_bid[block->meta.bid], "concurrent block bid duplicated");
            seen_bid[block->meta.bid] = 1;

            total_blocks++;
            total_pairs += block->meta.num_kv;
            for(k = 0; k < block->meta.num_kv; ++k) {
                check(pairs[k].key >= 0 && pairs[k].key < TOTAL_INSERTS,
                    "concurrent pair key out of range");
                check(!seen[pairs[k].key], "concurrent pair key duplicated");
                check(pairs[k].val == pairs[k].key + 1000,
                    "concurrent pair value mismatch");
                seen[pairs[k].key] = 1;
            }
            spill_forward_block_destroy(block);
        }
        free(args[i].returned);
    }

    {
        kv_pair_t *pairs = (kv_pair_t *)spill_forward_block_data(tail_block);
        int k;

        check(tail_block->meta.bid >= 0 && tail_block->meta.bid < (TOTAL_INSERTS / 2),
            "tail block bid out of range");
        check(!seen_bid[tail_block->meta.bid], "tail block bid duplicated");
        seen_bid[tail_block->meta.bid] = 1;

        total_blocks++;
        total_pairs += tail_block->meta.num_kv;
        for(k = 0; k < tail_block->meta.num_kv; ++k) {
            check(pairs[k].key >= 0 && pairs[k].key < TOTAL_INSERTS,
                "tail pair key out of range");
            check(!seen[pairs[k].key], "tail pair key duplicated");
            check(pairs[k].val == pairs[k].key + 1000,
                "tail pair value mismatch");
            seen[pairs[k].key] = 1;
        }
    }

    check(total_blocks == TOTAL_INSERTS / 2, "concurrent block count mismatch");
    check(total_pairs == TOTAL_INSERTS, "concurrent total pair count mismatch");
    for(i = 0; i < TOTAL_INSERTS; ++i) {
        check(seen[i], "missing concurrent pair");
    }
    for(i = 0; i < (TOTAL_INSERTS / 2); ++i) {
        check(seen_bid[i], "missing concurrent bid");
    }

    spill_forward_block_destroy(tail_block);
    spill_forward_destroy(spill_forward);
}

int main(void)
{
    block_counter_send_t counters[4];
    spill_forward_t *spill_forward;
    spill_forward_block_t *block;
    const char *part0 = "abcd";
    const char *part1 = "EFGH";
    const char *part2 = "I";
    const char *part3 = "jk";
    size_t block_size = sizeof(spill_forward_block_t) + 8;
    int i;

    test_invalid_args();

    for(i = 0; i < 4; ++i) {
        block_counter_send_init(&counters[i]);
    }

    spill_forward = spill_forward_create(7, 2, 2, block_size, counters);
    check(spill_forward != NULL, "create failed");

    block = spill_forward_fill(spill_forward, 1, 1, part0, 4);
    check(block == NULL, "first fill should not return a block");

    block = spill_forward_fill(spill_forward, 1, 1, part1, 4);
    check(block == NULL, "exact-full fill should not return a block");

    block = spill_forward_fill(spill_forward, 1, 1, part2, 1);
    check(block != NULL, "overflow fill should return previous block");
    check(block->meta.sid == 7, "returned block sid mismatch");
    check(block->meta.mid == 1, "returned block mid mismatch");
    check(block->meta.rid == 1, "returned block rid mismatch");
    check(block->meta.bid == 0, "returned block bid mismatch");
    check(block->meta.size == 8, "returned block size mismatch");
    check(block->meta.num_kv == 0, "returned block num_kv mismatch");
    check(block->meta.state == BLOCK_PARTITIONED, "returned block state mismatch");
    check(block->meta.flag == 0, "returned block flag mismatch");
    check(memcmp(spill_forward_block_data(block), "abcdEFGH", 8) == 0,
        "returned block payload mismatch");
    spill_forward_block_destroy(block);

    block = spill_forward_flush(spill_forward, 1, 1);
    check(block != NULL, "flush should return the current block");
    check(block->meta.bid == 1, "flushed block bid mismatch");
    check(block->meta.size == 1, "flushed block size mismatch");
    check(memcmp(spill_forward_block_data(block), "I", 1) == 0,
        "flushed block payload mismatch");
    spill_forward_block_destroy(block);

    block = spill_forward_flush(spill_forward, 1, 1);
    check(block == NULL, "empty flush should return NULL");

    block = spill_forward_fill(spill_forward, 0, 1, part3, 2);
    check(block == NULL, "independent slot fill should not return a block");

    block = spill_forward_flush(spill_forward, 0, 1);
    check(block != NULL, "independent slot flush should return a block");
    check(block->meta.bid == 0, "per-flow bid sequence mismatch");
    check(block->meta.mid == 0, "independent slot mid mismatch");
    check(block->meta.rid == 1, "independent slot rid mismatch");
    check(block->meta.size == 2, "independent slot size mismatch");
    check(memcmp(spill_forward_block_data(block), "jk", 2) == 0,
        "independent slot payload mismatch");
    spill_forward_block_destroy(block);

    spill_forward_destroy(spill_forward);
    for(i = 0; i < 4; ++i) {
        block_counter_send_destroy(&counters[i]);
    }

    test_concurrent_same_slot();

    puts("test_spill_forward: PASS");
    return 0;
}
