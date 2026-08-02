#include <pthread.h>
#include <sched.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

#include "block_counter.h"

#define SEND_THREADS 8
#define SEND_ITERS 50000
#define RECV_THREADS 8
#define RECV_ITERS 25000
#define PRESET_THREADS 4
#define PRESET_PRE_ITERS 5000
#define PRESET_POST_ITERS 10000
#define RESET_ROUNDS 100
#define RESET_THREADS 4
#define RESET_ITERS 4000

static void fail(const char *message) {
    fprintf(stderr, "%s\n", message);
    exit(1);
}

static void check(int condition, const char *message) {
    if(!condition) {
        fail(message);
    }
}

static uint32_t counter_total(uint64_t state) {
    return (uint32_t)(state >> 32);
}

static uint32_t counter_finished(uint64_t state) {
    return (uint32_t)state;
}

struct start_gate {
    int expected;
    int ready;
    int go;
};

static void start_gate_init(struct start_gate *gate, int expected) {
    gate->expected = expected;
    gate->ready = 0;
    gate->go = 0;
}

static void start_gate_wait(struct start_gate *gate) {
    __atomic_fetch_add(&(gate->ready), 1, __ATOMIC_SEQ_CST);
    while(__atomic_load_n(&(gate->go), __ATOMIC_SEQ_CST) == 0) {
        sched_yield();
    }
}

static void start_gate_release(struct start_gate *gate) {
    while(__atomic_load_n(&(gate->ready), __ATOMIC_SEQ_CST) != gate->expected) {
        sched_yield();
    }
    __atomic_store_n(&(gate->go), 1, __ATOMIC_SEQ_CST);
}

struct send_thread_arg {
    block_counter_send_t *counter;
    struct start_gate *gate;
    int *results;
    int iterations;
};

static void *send_thread_main(void *opaque) {
    struct send_thread_arg *arg = opaque;
    int i;

    start_gate_wait(arg->gate);
    for(i = 0; i < arg->iterations; ++i) {
        arg->results[i] = block_counter_send_next(arg->counter);
    }

    return NULL;
}

struct recv_thread_arg {
    block_counter_recv_t *counter;
    struct start_gate *gate;
    int iterations;
    int done_count;
};

static void *recv_thread_main(void *opaque) {
    struct recv_thread_arg *arg = opaque;
    int i;
    int local_done = 0;

    start_gate_wait(arg->gate);
    for(i = 0; i < arg->iterations; ++i) {
        if(block_counter_recv_register(arg->counter) == 1) {
            ++local_done;
        }
    }

    arg->done_count = local_done;
    return NULL;
}

struct staged_recv_thread_arg {
    block_counter_recv_t *counter;
    struct start_gate *pre_gate;
    struct start_gate *post_gate;
    int pre_iterations;
    int post_iterations;
    int pre_done_count;
    int post_done_count;
};

static void *staged_recv_thread_main(void *opaque) {
    struct staged_recv_thread_arg *arg = opaque;
    int i;
    int local_pre_done = 0;
    int local_post_done = 0;

    start_gate_wait(arg->pre_gate);
    for(i = 0; i < arg->pre_iterations; ++i) {
        if(block_counter_recv_register(arg->counter) == 1) {
            ++local_pre_done;
        }
    }

    start_gate_wait(arg->post_gate);
    for(i = 0; i < arg->post_iterations; ++i) {
        if(block_counter_recv_register(arg->counter) == 1) {
            ++local_post_done;
        }
    }

    arg->pre_done_count = local_pre_done;
    arg->post_done_count = local_post_done;
    return NULL;
}

static void test_send_unique_ids(void) {
    block_counter_send_t counter;
    pthread_t threads[SEND_THREADS];
    struct send_thread_arg args[SEND_THREADS];
    struct start_gate gate;
    int *results;
    unsigned char *seen;
    int total_results = SEND_THREADS * SEND_ITERS;
    int i;
    int j;

    results = calloc((size_t)total_results, sizeof(*results));
    seen = calloc((size_t)total_results, sizeof(*seen));
    check(results != NULL, "send test: failed to allocate results");
    check(seen != NULL, "send test: failed to allocate seen bitmap");

    block_counter_send_init(&counter);
    start_gate_init(&gate, SEND_THREADS);

    for(i = 0; i < SEND_THREADS; ++i) {
        args[i].counter = &counter;
        args[i].gate = &gate;
        args[i].results = results + (i * SEND_ITERS);
        args[i].iterations = SEND_ITERS;
        check(pthread_create(&threads[i], NULL, send_thread_main, &args[i]) == 0,
            "send test: pthread_create failed");
    }

    start_gate_release(&gate);

    for(i = 0; i < SEND_THREADS; ++i) {
        check(pthread_join(threads[i], NULL) == 0, "send test: pthread_join failed");
    }

    for(i = 0; i < SEND_THREADS; ++i) {
        for(j = 0; j < SEND_ITERS; ++j) {
            int value = args[i].results[j];
            check(value >= 0 && value < total_results,
                "send test: observed out-of-range block id");
            check(seen[value] == 0, "send test: duplicate block id observed");
            seen[value] = 1;
        }
    }

    for(i = 0; i < total_results; ++i) {
        check(seen[i] == 1, "send test: missing block id in result set");
    }

    check(__atomic_load_n(&(counter.next_bid), __ATOMIC_SEQ_CST) == total_results,
        "send test: final next_bid mismatch");

    block_counter_send_reset(&counter);
    check(block_counter_send_next(&counter) == 0, "send test: reset did not restart at 0");

    free(seen);
    free(results);
}

static void test_recv_single_completion(void) {
    block_counter_recv_t counter;
    pthread_t threads[RECV_THREADS];
    struct recv_thread_arg args[RECV_THREADS];
    struct start_gate gate;
    uint64_t state;
    int total_regs = RECV_THREADS * RECV_ITERS;
    int done_count = 0;
    int i;

    block_counter_recv_init(&counter);
    block_counter_recv_set(&counter, total_regs - 1);
    start_gate_init(&gate, RECV_THREADS);

    for(i = 0; i < RECV_THREADS; ++i) {
        args[i].counter = &counter;
        args[i].gate = &gate;
        args[i].iterations = RECV_ITERS;
        args[i].done_count = 0;
        check(pthread_create(&threads[i], NULL, recv_thread_main, &args[i]) == 0,
            "recv completion test: pthread_create failed");
    }

    start_gate_release(&gate);

    for(i = 0; i < RECV_THREADS; ++i) {
        check(pthread_join(threads[i], NULL) == 0,
            "recv completion test: pthread_join failed");
        done_count += args[i].done_count;
    }

    check(done_count == 1, "recv completion test: completion should be reported exactly once");

    state = __atomic_load_n(&(counter.state), __ATOMIC_SEQ_CST);
    check(counter_total(state) == (uint32_t)total_regs,
        "recv completion test: total_bid mismatch");
    check(counter_finished(state) == (uint32_t)total_regs,
        "recv completion test: finished_bid mismatch");
}

static void test_recv_set_after_partial_registration(void) {
    block_counter_recv_t counter;
    pthread_t threads[PRESET_THREADS];
    struct staged_recv_thread_arg args[PRESET_THREADS];
    struct start_gate pre_gate;
    struct start_gate post_gate;
    uint64_t state;
    int pre_total = PRESET_THREADS * PRESET_PRE_ITERS;
    int post_total = PRESET_THREADS * PRESET_POST_ITERS;
    int total_regs = pre_total + post_total;
    int done_count = 0;
    int i;

    block_counter_recv_init(&counter);
    start_gate_init(&pre_gate, PRESET_THREADS);
    start_gate_init(&post_gate, PRESET_THREADS);

    for(i = 0; i < PRESET_THREADS; ++i) {
        args[i].counter = &counter;
        args[i].pre_gate = &pre_gate;
        args[i].post_gate = &post_gate;
        args[i].pre_iterations = PRESET_PRE_ITERS;
        args[i].post_iterations = PRESET_POST_ITERS;
        args[i].pre_done_count = 0;
        args[i].post_done_count = 0;
        check(pthread_create(&threads[i], NULL, staged_recv_thread_main, &args[i]) == 0,
            "recv staged test: pthread_create failed");
    }

    start_gate_release(&pre_gate);
    while(__atomic_load_n(&(post_gate.ready), __ATOMIC_SEQ_CST) != PRESET_THREADS) {
        sched_yield();
    }

    state = __atomic_load_n(&(counter.state), __ATOMIC_SEQ_CST);
    while(counter_finished(state) != (uint32_t)pre_total) {
        state = __atomic_load_n(&(counter.state), __ATOMIC_SEQ_CST);
        sched_yield();
    }

    check(counter_total(state) == 0, "recv staged test: total should still be unset");
    block_counter_recv_set(&counter, total_regs - 1);
    start_gate_release(&post_gate);

    for(i = 0; i < PRESET_THREADS; ++i) {
        check(pthread_join(threads[i], NULL) == 0, "recv staged test: pthread_join failed");
        check(args[i].pre_done_count == 0,
            "recv staged test: pre-set registrations must not report completion");
        done_count += args[i].post_done_count;
    }

    check(done_count == 1, "recv staged test: completion should be reported exactly once");

    state = __atomic_load_n(&(counter.state), __ATOMIC_SEQ_CST);
    check(counter_total(state) == (uint32_t)total_regs, "recv staged test: total_bid mismatch");
    check(counter_finished(state) == (uint32_t)total_regs,
        "recv staged test: finished_bid mismatch");
}

static void test_recv_reset_reuse(void) {
    block_counter_recv_t counter;
    pthread_t threads[RESET_THREADS];
    struct recv_thread_arg args[RESET_THREADS];
    struct start_gate gate;
    uint64_t state;
    int total_regs = RESET_THREADS * RESET_ITERS;
    int round;
    int i;

    block_counter_recv_init(&counter);

    for(round = 0; round < RESET_ROUNDS; ++round) {
        int done_count = 0;

        block_counter_recv_reset(&counter);
        block_counter_recv_set(&counter, total_regs - 1);
        start_gate_init(&gate, RESET_THREADS);

        for(i = 0; i < RESET_THREADS; ++i) {
            args[i].counter = &counter;
            args[i].gate = &gate;
            args[i].iterations = RESET_ITERS;
            args[i].done_count = 0;
            check(pthread_create(&threads[i], NULL, recv_thread_main, &args[i]) == 0,
                "recv reset test: pthread_create failed");
        }

        start_gate_release(&gate);

        for(i = 0; i < RESET_THREADS; ++i) {
            check(pthread_join(threads[i], NULL) == 0,
                "recv reset test: pthread_join failed");
            done_count += args[i].done_count;
        }

        check(done_count == 1, "recv reset test: completion should be reported exactly once");

        state = __atomic_load_n(&(counter.state), __ATOMIC_SEQ_CST);
        check(counter_total(state) == (uint32_t)total_regs,
            "recv reset test: total_bid mismatch");
        check(counter_finished(state) == (uint32_t)total_regs,
            "recv reset test: finished_bid mismatch");
    }

    block_counter_recv_reset(&counter);
    state = __atomic_load_n(&(counter.state), __ATOMIC_SEQ_CST);
    check(counter_total(state) == 0, "recv reset test: total should be zero after reset");
    check(counter_finished(state) == 0, "recv reset test: finished should be zero after reset");
}

static void test_api_safety(void) {
    block_counter_send_t send_counter;
    block_counter_recv_t recv_counter;
    uint64_t state;

    block_counter_send_init(NULL);
    block_counter_send_reset(NULL);
    block_counter_send_destroy(NULL);
    check(block_counter_send_next(NULL) == -1,
        "api safety: send_next(NULL) should return -1");

    block_counter_recv_init(NULL);
    block_counter_recv_reset(NULL);
    block_counter_recv_set(NULL, 3);
    block_counter_recv_destroy(NULL);
    check(block_counter_recv_register(NULL) == 0,
        "api safety: recv_register(NULL) should return 0");

    block_counter_recv_init(&recv_counter);
    block_counter_recv_set(&recv_counter, -1);
    state = __atomic_load_n(&(recv_counter.state), __ATOMIC_SEQ_CST);
    check(counter_total(state) == 0 && counter_finished(state) == 0,
        "api safety: negative bid should be ignored");

    block_counter_recv_set(&recv_counter, 9);
    block_counter_recv_set(&recv_counter, 1);
    state = __atomic_load_n(&(recv_counter.state), __ATOMIC_SEQ_CST);
    check(counter_total(state) == 10,
        "api safety: duplicate total set should not clobber prior total");
    check(counter_finished(state) == 0,
        "api safety: duplicate total set should not change finished count");

    block_counter_send_init(&send_counter);
    check(block_counter_send_next(&send_counter) == 0,
        "api safety: normal send counter still works");
}

int main(void) {
    test_send_unique_ids();
    test_recv_single_completion();
    test_recv_set_after_partial_registration();
    test_recv_reset_reuse();
    test_api_safety();

    puts("block_counter_mt_test: PASS");
    return 0;
}
