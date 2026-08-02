#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>

#include "sorter_array.h"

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

static int is_sorted(const kv_pair_t *pairs, size_t n)
{
    size_t i;

    for(i = 1; i < n; ++i) {
        if(pairs[i].key < pairs[i - 1].key) {
            return 0;
        }
    }

    return 1;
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
    check(pthread_mutex_init(&gate->lock, NULL) == 0, "start gate mutex init failed");
    check(pthread_cond_init(&gate->cv, NULL) == 0, "start gate cond init failed");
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

struct concurrent_arg {
    sorter_array_t *arr;
    struct start_gate *gate;
    kv_pair_t *pairs;
    size_t count;
    int col;
};

static void *concurrent_insert_main(void *opaque)
{
    struct concurrent_arg *arg = (struct concurrent_arg *)opaque;

    start_gate_wait(arg->gate);
    check(sorter_array_insert(arg->arr, arg->col, arg->pairs, arg->count) == 0,
        "concurrent insert failed");
    return NULL;
}

static void test_api_safety(void)
{
    sorter_array_t *arr;
    kv_pair_t pair = {3, 30};
    size_t out_count = 999;

    check(sorter_array_init(0) == NULL, "sorter_array_init should reject zero sorters");

    arr = sorter_array_init(1);
    check(arr != NULL, "sorter_array_init(1) failed");

    check(sorter_array_insert(arr, -1, &pair, 1) == -1,
        "negative reducer index should be rejected");
    check(sorter_array_insert(arr, 0, NULL, 1) == -1,
        "NULL unsorted input should be rejected");
    check(sorter_array_insert_sorted(arr, 0, NULL, 1) == -1,
        "NULL sorted input should be rejected");
    check(sorter_array_insert(arr, 0, NULL, 0) == 0,
        "zero-count insert should be a no-op");
    check(sorter_array_dump(NULL, 0, &out_count) == NULL,
        "dump on NULL array should return NULL");
    check(out_count == 0, "dump on NULL array should zero out_count");

    sorter_array_destroy(NULL);
    sorter_array_destroy(&arr);
    check(arr == NULL, "sorter_array_destroy should clear pointer");
}

static void test_concurrent_same_slot(void)
{
    enum { THREADS = 4, PAIRS_PER_THREAD = 256 };
    sorter_array_t *arr;
    pthread_t threads[THREADS];
    struct concurrent_arg args[THREADS];
    struct start_gate gate;
    kv_pair_t *all_pairs;
    kv_pair_t *out;
    size_t out_count;
    size_t total_pairs = THREADS * PAIRS_PER_THREAD;
    size_t i;

    arr = sorter_array_init(1);
    check(arr != NULL, "concurrent sorter_array_init failed");

    all_pairs = calloc(total_pairs, sizeof(*all_pairs));
    check(all_pairs != NULL, "concurrent pair allocation failed");

    for(i = 0; i < total_pairs; ++i) {
        all_pairs[i].key = (int)(total_pairs - i);
        all_pairs[i].val = (int)i;
    }

    start_gate_init(&gate, THREADS);
    for(i = 0; i < THREADS; ++i) {
        args[i].arr = arr;
        args[i].gate = &gate;
        args[i].pairs = all_pairs + (i * PAIRS_PER_THREAD);
        args[i].count = PAIRS_PER_THREAD;
        args[i].col = 0;
        check(pthread_create(&threads[i], NULL, concurrent_insert_main, &args[i]) == 0,
            "concurrent pthread_create failed");
    }

    start_gate_release(&gate);
    for(i = 0; i < THREADS; ++i) {
        check(pthread_join(threads[i], NULL) == 0, "concurrent pthread_join failed");
    }
    start_gate_destroy(&gate);

    out = sorter_array_dump(arr, 0, &out_count);
    check(out != NULL, "concurrent dump returned NULL");
    check(out_count == total_pairs, "concurrent dump count mismatch");
    check(is_sorted(out, out_count), "concurrent dump output not sorted");
    free(out);

    free(all_pairs);
    sorter_array_destroy(&arr);
}

int main(void)
{
    sorter_array_t *arr;
    kv_pair_t reducer0_a[] = {
        {7, 70}, {1, 10}, {4, 40}
    };
    kv_pair_t reducer0_b[] = {
        {3, 30}, {2, 20}
    };
    kv_pair_t reducer1[] = {
        {9, 90}, {5, 50}, {6, 60}
    };
    kv_pair_t *out;
    size_t out_count;

    test_api_safety();

    arr = sorter_array_init(3);
    check(arr != NULL, "sorter_array_init failed");

    check(sorter_array_insert(arr, 0, reducer0_a, 3) == 0,
        "reducer 0 first insert failed");
    check(sorter_array_insert(arr, 1, reducer1, 3) == 0,
        "reducer 1 insert failed");

    sorter_array_merge_intermediate(arr, 0);

    check(sorter_array_insert(arr, 0, reducer0_b, 2) == 0,
        "reducer 0 second insert failed");

    out = sorter_array_dump(arr, 0, &out_count);
    check(out != NULL, "reducer 0 dump returned NULL");
    check(out_count == 5, "reducer 0 dump count mismatch");
    check(is_sorted(out, out_count), "reducer 0 output not sorted");
    check(out[0].key == 1 && out[1].key == 2 && out[2].key == 3
        && out[3].key == 4 && out[4].key == 7,
        "reducer 0 key order mismatch");
    free(out);

    out = sorter_array_dump(arr, 1, &out_count);
    check(out != NULL, "reducer 1 dump returned NULL");
    check(out_count == 3, "reducer 1 dump count mismatch");
    check(is_sorted(out, out_count), "reducer 1 output not sorted");
    check(out[0].key == 5 && out[1].key == 6 && out[2].key == 9,
        "reducer 1 key order mismatch");
    free(out);

    out = sorter_array_dump(arr, 2, &out_count);
    check(out == NULL, "empty reducer dump should return NULL");
    check(out_count == 0, "empty reducer dump count should be 0");

    out = sorter_array_dump(arr, 0, &out_count);
    check(out == NULL, "dump should reset reducer 0");
    check(out_count == 0, "reset reducer 0 count should be 0");

    check(sorter_array_insert(arr, 0, reducer1, 3) == 0,
        "reducer 0 insert after reset failed");
    out = sorter_array_dump(arr, 0, &out_count);
    check(out != NULL, "dump after reset returned NULL");
    check(out_count == 3, "dump after reset count mismatch");
    check(is_sorted(out, out_count), "dump after reset not sorted");
    free(out);

    sorter_array_destroy(&arr);
    check(arr == NULL, "sorter_array_destroy should clear pointer");

    test_concurrent_same_slot();

    puts("test_sorter_array: PASS");
    return 0;
}
