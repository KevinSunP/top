#include <errno.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sched.h>

#include "mempool.h"

#define DEFAULT_THREADS 8
#define DEFAULT_ITERATIONS 200000
#define DEFAULT_ELEMENTS 4096
#define LOCAL_SLOT_CAP 64

struct stress_ctx {
    mempool_t *pool;
    void *base;
    size_t ele_size;
    size_t elements;
    size_t iterations;
    atomic_int *states; /* 0: free, 1: allocated */
    atomic_int errors;
    pthread_mutex_t start_lock;
    pthread_cond_t start_cv;
    size_t start_ready;
    int start_go;
};

struct worker_arg {
    struct stress_ctx *ctx;
    unsigned int tid;
    int remote_mode;
};

static void record_error(struct stress_ctx *ctx, const char *msg, void *addr)
{
    int old = atomic_fetch_add_explicit(&ctx->errors, 1, memory_order_relaxed);
    if(old < 32) {
        fprintf(stderr, "[TEST][ERROR] %s (addr=%p)\n", msg, addr);
    }
}

static inline uint32_t xorshift32(uint32_t *state)
{
    uint32_t x = *state;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    *state = x;
    return x;
}

static inline size_t ptr_to_index(struct stress_ctx *ctx, void *addr)
{
    uintptr_t diff = (uintptr_t)((char *)addr - (char *)ctx->base);
    return (size_t)(diff / ctx->ele_size);
}

static void wait_for_start(struct stress_ctx *ctx)
{
    pthread_mutex_lock(&ctx->start_lock);
    ctx->start_ready++;
    while(!ctx->start_go) {
        pthread_cond_wait(&ctx->start_cv, &ctx->start_lock);
    }
    pthread_mutex_unlock(&ctx->start_lock);
}

static void *worker_main(void *opaque)
{
    struct worker_arg *arg = (struct worker_arg *)opaque;
    struct stress_ctx *ctx = arg->ctx;
    void *held[LOCAL_SLOT_CAP] = {0};
    size_t held_count = 0;
    uint32_t rng = 0x9E3779B9u ^ (arg->tid * 2654435761u);
    size_t i;

    wait_for_start(ctx);

    for(i = 0; i < ctx->iterations; ++i) {
        uint32_t r = xorshift32(&rng);
        int do_alloc = (held_count == 0) || ((r & 1u) != 0 && held_count < LOCAL_SLOT_CAP);

        if(do_alloc) {
            void *p = arg->remote_mode ? mempool_remote_alloc(ctx->pool) : mempool_alloc(ctx->pool);
            if(p == NULL) {
                continue;
            }

            if(p < ctx->base || p >= (void *)((char *)ctx->base + ctx->elements * ctx->ele_size)) {
                record_error(ctx, "allocation out of pool range", p);
                continue;
            }

            if((((uintptr_t)((char *)p - (char *)ctx->base)) % ctx->ele_size) != 0) {
                record_error(ctx, "allocation not aligned to element size", p);
                continue;
            }

            if(held_count >= LOCAL_SLOT_CAP) {
                record_error(ctx, "thread-local hold capacity exceeded", p);
                continue;
            }

            size_t idx = ptr_to_index(ctx, p);
            if(idx >= ctx->elements) {
                record_error(ctx, "allocation index out of range", p);
                continue;
            }

            int expected = 0;
            if(!atomic_compare_exchange_strong_explicit(&ctx->states[idx],
                                                        &expected,
                                                        1,
                                                        memory_order_acq_rel,
                                                        memory_order_relaxed)) {
                record_error(ctx, "duplicate allocation detected", p);
                continue;
            }

            held[held_count++] = p;
        } else {
            size_t slot = (size_t)(r % held_count);
            void *p = held[slot];
            held[slot] = held[held_count - 1];
            held[held_count - 1] = NULL;
            held_count--;

            size_t idx = ptr_to_index(ctx, p);
            int expected = 1;
            if(!atomic_compare_exchange_strong_explicit(&ctx->states[idx],
                                                        &expected,
                                                        0,
                                                        memory_order_acq_rel,
                                                        memory_order_relaxed)) {
                record_error(ctx, "double free or state corruption before free", p);
                continue;
            }

            if(arg->remote_mode) {
                mempool_remote_free(ctx->pool, p);
            } else {
                mempool_free(ctx->pool, p);
            }
        }
    }

    for(i = 0; i < held_count; ++i) {
        void *p = held[i];
        size_t idx = ptr_to_index(ctx, p);
        int expected = 1;
        if(!atomic_compare_exchange_strong_explicit(&ctx->states[idx],
                                                    &expected,
                                                    0,
                                                    memory_order_acq_rel,
                                                    memory_order_relaxed)) {
            record_error(ctx, "double free/state mismatch during drain", p);
            continue;
        }
        if(arg->remote_mode) {
            mempool_remote_free(ctx->pool, p);
        } else {
            mempool_free(ctx->pool, p);
        }
    }

    return NULL;
}

static int validate_pool_drained(struct stress_ctx *ctx, int remote_mode)
{
    unsigned char *seen = calloc(ctx->elements, sizeof(*seen));
    void **taken = calloc(ctx->elements, sizeof(*taken));
    size_t count = 0;
    int ok = 1;

    if(seen == NULL || taken == NULL) {
        fprintf(stderr, "[TEST][ERROR] validate_pool_drained alloc failed\n");
        free(seen);
        free(taken);
        return 0;
    }

    for(;;) {
        void *p = remote_mode ? mempool_remote_alloc(ctx->pool) : mempool_alloc(ctx->pool);
        size_t idx;
        if(p == NULL) {
            break;
        }
        if(count >= ctx->elements) {
            fprintf(stderr, "[TEST][ERROR] allocated more elements than capacity\n");
            ok = 0;
            break;
        }

        if(p < ctx->base || p >= (void *)((char *)ctx->base + ctx->elements * ctx->ele_size)) {
            fprintf(stderr, "[TEST][ERROR] drained allocation out of range %p\n", p);
            ok = 0;
            break;
        }

        idx = ptr_to_index(ctx, p);
        if(idx >= ctx->elements) {
            fprintf(stderr, "[TEST][ERROR] drained allocation index out of range %zu\n", idx);
            ok = 0;
            break;
        }

        if(seen[idx]) {
            fprintf(stderr, "[TEST][ERROR] duplicate element during full drain (idx=%zu)\n", idx);
            ok = 0;
            break;
        }

        seen[idx] = 1;
        taken[count++] = p;
    }

    if(ok && count != ctx->elements) {
        fprintf(stderr, "[TEST][ERROR] drained count mismatch: got %zu expected %zu\n", count, ctx->elements);
        ok = 0;
    }

    for(size_t i = 0; i < count; ++i) {
        if(remote_mode) {
            mempool_remote_free(ctx->pool, taken[i]);
        } else {
            mempool_free(ctx->pool, taken[i]);
        }
    }

    free(seen);
    free(taken);
    return ok;
}

static int run_api_case(void)
{
    char backing[4 * 64];
    void *owned_addr = NULL;
    mempool_t *pool;
    mempool_t *owned_pool;
    void *ptrs[4];
    void *extra;
    size_t i;
    int ok = 1;

    if(mempool_create_by_addr(NULL, sizeof(backing), 64) != NULL) {
        fprintf(stderr, "[TEST][ERROR] api: create_by_addr(NULL, ...) should fail\n");
        ok = 0;
    }
    if(mempool_create_by_addr(backing, sizeof(backing), 0) != NULL) {
        fprintf(stderr, "[TEST][ERROR] api: create_by_addr ele_size=0 should fail\n");
        ok = 0;
    }
    if(mempool_create_by_size(NULL, sizeof(backing), 64) != NULL) {
        fprintf(stderr, "[TEST][ERROR] api: create_by_size(NULL, ...) should fail\n");
        ok = 0;
    }

    pool = mempool_create_by_addr(backing, sizeof(backing), 64);
    if(pool == NULL) {
        fprintf(stderr, "[TEST][ERROR] api: create_by_addr failed\n");
        return 1;
    }

    for(i = 0; i < 4; ++i) {
        ptrs[i] = mempool_alloc(pool);
        if(ptrs[i] == NULL) {
            fprintf(stderr, "[TEST][ERROR] api: early allocation failure at %zu\n", i);
            ok = 0;
        }
    }

    extra = mempool_alloc(pool);
    if(extra != NULL) {
        fprintf(stderr, "[TEST][ERROR] api: allocation past capacity should return NULL\n");
        ok = 0;
    }

    mempool_free(pool, (char *)backing + 1);
    mempool_free(pool, ptrs[0]);
    mempool_free(pool, ptrs[0]);

    extra = mempool_alloc(pool);
    if(extra != ptrs[0]) {
        fprintf(stderr, "[TEST][ERROR] api: freed slot was not reused exactly once\n");
        ok = 0;
    }
    if(mempool_alloc(pool) != NULL) {
        fprintf(stderr, "[TEST][ERROR] api: invalid/double free created extra capacity\n");
        ok = 0;
    }

    mempool_free(pool, extra);
    for(i = 1; i < 4; ++i) {
        mempool_free(pool, ptrs[i]);
    }

    for(i = 0; i < 4; ++i) {
        ptrs[i] = mempool_alloc(pool);
        if(ptrs[i] == NULL) {
            fprintf(stderr, "[TEST][ERROR] api: failed to fully recover pool at %zu\n", i);
            ok = 0;
        }
    }
    if(mempool_alloc(pool) != NULL) {
        fprintf(stderr, "[TEST][ERROR] api: recovered pool exceeded capacity\n");
        ok = 0;
    }
    for(i = 0; i < 4; ++i) {
        mempool_free(pool, ptrs[i]);
    }

    mempool_destroy(NULL);
    mempool_remote_destroy(NULL);
    mempool_destroy(pool);

    owned_pool = mempool_create_by_size(&owned_addr, 4 * 64, 64);
    if(owned_pool == NULL || owned_addr == NULL) {
        fprintf(stderr, "[TEST][ERROR] api: create_by_size failed\n");
        ok = 0;
    }
    mempool_destroy_and_free(owned_pool);
    mempool_destroy_and_free(NULL);

    if(!ok) {
        fprintf(stderr, "[TEST] api-mempool: FAIL\n");
        return 1;
    }

    printf("[TEST] api-mempool: PASS\n");
    return 0;
}

static int run_stress_case(const char *name,
                           int remote_mode,
                           size_t threads,
                           size_t iterations,
                           size_t elements,
                           size_t ele_size)
{
    struct stress_ctx ctx;
    pthread_t *workers;
    struct worker_arg *args;
    int rc = 0;
    int ok;

    memset(&ctx, 0, sizeof(ctx));
    ctx.ele_size = ele_size;
    ctx.elements = elements;
    ctx.iterations = iterations;

    ctx.base = malloc(elements * ele_size);
    if(ctx.base == NULL) {
        fprintf(stderr, "[TEST][ERROR] %s: backing memory alloc failed\n", name);
        return 1;
    }

    ctx.states = calloc(elements, sizeof(*ctx.states));
    if(ctx.states == NULL) {
        fprintf(stderr, "[TEST][ERROR] %s: state alloc failed\n", name);
        free(ctx.base);
        return 1;
    }
    for(size_t i = 0; i < elements; ++i) {
        atomic_init(&ctx.states[i], 0);
    }

    if(remote_mode) {
        ctx.pool = mempool_remote_create_by_addr(ctx.base, elements * ele_size, ele_size);
    } else {
        ctx.pool = mempool_create_by_addr(ctx.base, elements * ele_size, ele_size);
    }

    if(ctx.pool == NULL) {
        fprintf(stderr, "[TEST][ERROR] %s: pool create failed\n", name);
        free(ctx.states);
        free(ctx.base);
        return 1;
    }

    workers = calloc(threads, sizeof(*workers));
    args = calloc(threads, sizeof(*args));
    if(workers == NULL || args == NULL) {
        fprintf(stderr, "[TEST][ERROR] %s: worker alloc failed\n", name);
        free(workers);
        free(args);
        if(remote_mode) {
            mempool_remote_destroy(ctx.pool);
        } else {
            mempool_destroy(ctx.pool);
        }
        free(ctx.states);
        free(ctx.base);
        return 1;
    }

    if(pthread_mutex_init(&ctx.start_lock, NULL) != 0 || pthread_cond_init(&ctx.start_cv, NULL) != 0) {
        fprintf(stderr, "[TEST][ERROR] %s: start gate init failed\n", name);
        free(workers);
        free(args);
        if(remote_mode) {
            mempool_remote_destroy(ctx.pool);
        } else {
            mempool_destroy(ctx.pool);
        }
        free(ctx.states);
        free(ctx.base);
        return 1;
    }

    for(size_t i = 0; i < threads; ++i) {
        args[i].ctx = &ctx;
        args[i].tid = (unsigned int)i;
        args[i].remote_mode = remote_mode;
        rc = pthread_create(&workers[i], NULL, worker_main, &args[i]);
        if(rc != 0) {
            fprintf(stderr, "[TEST][ERROR] %s: pthread_create failed (%s)\n", name, strerror(rc));
            atomic_fetch_add_explicit(&ctx.errors, 1, memory_order_relaxed);
            threads = i;
            break;
        }
    }

    pthread_mutex_lock(&ctx.start_lock);
    while(ctx.start_ready < threads) {
        pthread_mutex_unlock(&ctx.start_lock);
        sched_yield();
        pthread_mutex_lock(&ctx.start_lock);
    }
    ctx.start_go = 1;
    pthread_cond_broadcast(&ctx.start_cv);
    pthread_mutex_unlock(&ctx.start_lock);

    for(size_t i = 0; i < threads; ++i) {
        pthread_join(workers[i], NULL);
    }

    pthread_cond_destroy(&ctx.start_cv);
    pthread_mutex_destroy(&ctx.start_lock);

    ok = (atomic_load_explicit(&ctx.errors, memory_order_relaxed) == 0);
    if(ok) {
        ok = validate_pool_drained(&ctx, remote_mode);
    }

    if(remote_mode) {
        mempool_remote_destroy(ctx.pool);
    } else {
        mempool_destroy(ctx.pool);
    }

    free(workers);
    free(args);
    free(ctx.states);
    free(ctx.base);

    if(!ok) {
        fprintf(stderr, "[TEST] %s: FAIL\n", name);
        return 1;
    }

    printf("[TEST] %s: PASS\n", name);
    return 0;
}

int main(int argc, char **argv)
{
    size_t threads = DEFAULT_THREADS;
    size_t iterations = DEFAULT_ITERATIONS;
    size_t elements = DEFAULT_ELEMENTS;
    size_t ele_size = 64;
    int failures = 0;

    if(argc > 1) {
        threads = (size_t)strtoul(argv[1], NULL, 10);
    }
    if(argc > 2) {
        iterations = (size_t)strtoul(argv[2], NULL, 10);
    }
    if(argc > 3) {
        elements = (size_t)strtoul(argv[3], NULL, 10);
    }

    if(threads == 0 || iterations == 0 || elements < 2 || ele_size < MEMPOOL_META_LEN) {
        fprintf(stderr, "Usage: %s [threads] [iterations] [elements]\n", argv[0]);
        return 2;
    }

    printf("Running stress with threads=%zu iterations=%zu elements=%zu ele_size=%zu\n",
           threads,
           iterations,
           elements,
           ele_size);

    failures += run_api_case();
    failures += run_stress_case("local-mempool", 0, threads, iterations, elements, ele_size);
    failures += run_stress_case("remote-mempool", 1, threads, iterations, elements, ele_size);

    if(failures != 0) {
        fprintf(stderr, "[TEST] overall: FAIL (%d case(s))\n", failures);
        return 1;
    }

    printf("[TEST] overall: PASS\n");
    return 0;
}
