/*
 * rnet_buf.c — Buffer pool and receive-slot ring management for RNET
 *
 * Send pool: lock-free bitmap allocator over a single registered MR.
 * Each block holds struct rnet_block_meta + payload.
 *
 * Receive-slot rings: one per source peer.  Registered MR covering all
 * slots.  Atomic slot-state tracking.  Pre-posted recv WRs for
 * WRITE_WITH_IMM notifications.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <sys/mman.h>

#include <rnet/rnet_internal.h>

struct rnet_ctx g_rnet;

/* -------------------------------------------------------------------------
 * Send pool
 * ---------------------------------------------------------------------- */

int rnet_send_pool_init(struct rnet_send_pool *pool, struct ibv_pd *pd,
                         uint32_t block_size, uint32_t num_blocks)
{
    int access_flags;

    if (!block_size || !num_blocks)
        return EINVAL;
    if (block_size < RNET_META_SIZE)
        return EINVAL;

    memset(pool, 0, sizeof(*pool));
    pool->block_size = block_size;
    pool->num_blocks = num_blocks;
    pool->total_size = (size_t)block_size * num_blocks;

    /* Allocate page-aligned memory */
    pool->mem = mmap(NULL, pool->total_size,
                     PROT_READ | PROT_WRITE,
                     MAP_ANONYMOUS | MAP_PRIVATE | MAP_HUGETLB,
                     -1, 0);
    if (pool->mem == MAP_FAILED)
        pool->mem = mmap(NULL, pool->total_size,
                         PROT_READ | PROT_WRITE,
                         MAP_ANONYMOUS | MAP_PRIVATE,
                         -1, 0);
    if (pool->mem == MAP_FAILED) {
        int err = errno;
        fprintf(stderr, "rnet: send pool mmap (%zu bytes) failed: %s\n",
                pool->total_size, strerror(err));
        return err;
    }

    /* Register MR with remote write access (for incoming data we don't
     * need remote write on the send pool, but it doesn't hurt) */
    access_flags = IBV_ACCESS_LOCAL_WRITE |
                   IBV_ACCESS_REMOTE_WRITE |
                   IBV_ACCESS_REMOTE_READ;
    pool->mr = ibv_reg_mr(pd, pool->mem, pool->total_size, access_flags);
    if (!pool->mr) {
        int err = errno;
        fprintf(stderr, "rnet: send pool ibv_reg_mr failed: %s\n",
                strerror(err));
        munmap(pool->mem, pool->total_size);
        pool->mem = NULL;
        return err ? err : EIO;
    }

    /* Lock-free bitmap allocator */
    pool->mp = mempool_create_by_addr(pool->mem, pool->total_size, block_size);
    if (!pool->mp) {
        fprintf(stderr, "rnet: send pool mempool_create failed\n");
        ibv_dereg_mr(pool->mr);
        pool->mr = NULL;
        munmap(pool->mem, pool->total_size);
        pool->mem = NULL;
        return ENOMEM;
    }

    /* Block state tracking: all start FREE */
    pool->block_states = calloc(num_blocks, sizeof(*pool->block_states));
    if (!pool->block_states) {
        mempool_destroy(pool->mp);
        pool->mp = NULL;
        ibv_dereg_mr(pool->mr);
        pool->mr = NULL;
        munmap(pool->mem, pool->total_size);
        pool->mem = NULL;
        return ENOMEM;
    }
    for (uint32_t i = 0; i < num_blocks; i++)
        atomic_init(&pool->block_states[i], SEND_BLOCK_FREE);
    atomic_init(&pool->allocated_blocks, 0);

    return 0;
}

void rnet_send_pool_destroy(struct rnet_send_pool *pool)
{
    if (!pool)
        return;
    free(pool->block_states);
    pool->block_states = NULL;
    if (pool->mp) {
        mempool_destroy(pool->mp);
        pool->mp = NULL;
    }
    if (pool->mr) {
        ibv_dereg_mr(pool->mr);
        pool->mr = NULL;
    }
    if (pool->mem) {
        munmap(pool->mem, pool->total_size);
        pool->mem = NULL;
    }
}

void *rnet_send_pool_alloc(struct rnet_send_pool *pool)
{
    void *buf;

    if (!pool || !pool->mp)
        return NULL;
    buf = mempool_alloc(pool->mp);
    if (buf)
        atomic_fetch_add_explicit(&pool->allocated_blocks, 1,
                                  memory_order_relaxed);
    return buf;
}

void rnet_send_pool_free(struct rnet_send_pool *pool, void *buf)
{
    if (!pool || !buf)
        return;
    mempool_free(pool->mp, buf);
    atomic_fetch_sub_explicit(&pool->allocated_blocks, 1,
                              memory_order_relaxed);
}

int rnet_send_pool_index(struct rnet_send_pool *pool, void *buf)
{
    ptrdiff_t offset;
    if (!pool || !pool->mem || !buf)
        return -1;
    offset = (char *)buf - (char *)pool->mem;
    if (offset < 0 || (size_t)offset >= pool->total_size)
        return -1;
    if ((size_t)offset % pool->block_size != 0)
        return -1;
    return (int)((size_t)offset / pool->block_size);
}

/* -------------------------------------------------------------------------
 * Receive-slot ring
 * ---------------------------------------------------------------------- */

int rnet_recv_ring_init(struct rnet_recv_ring *ring, struct ibv_pd *pd,
                         uint32_t slot_size, uint32_t num_slots,
                         uint32_t initial_credits)
{
    int access_flags;

    if (!slot_size || !num_slots || initial_credits > num_slots)
        return EINVAL;
    if (slot_size < RNET_META_SIZE)
        return EINVAL;

    memset(ring, 0, sizeof(*ring));
    ring->slot_size      = slot_size;
    ring->num_slots      = num_slots;
    ring->initial_credits = initial_credits;
    ring->total_size     = (size_t)slot_size * num_slots;

    /* Allocate page-aligned memory */
    ring->mem = mmap(NULL, ring->total_size,
                     PROT_READ | PROT_WRITE,
                     MAP_ANONYMOUS | MAP_PRIVATE | MAP_HUGETLB,
                     -1, 0);
    if (ring->mem == MAP_FAILED)
        ring->mem = mmap(NULL, ring->total_size,
                         PROT_READ | PROT_WRITE,
                         MAP_ANONYMOUS | MAP_PRIVATE,
                         -1, 0);
    if (ring->mem == MAP_FAILED) {
        int err = errno;
        fprintf(stderr, "rnet: recv ring mmap (%zu bytes) failed: %s\n",
                ring->total_size, strerror(err));
        return err;
    }

    /* Register MR with remote write access */
    access_flags = IBV_ACCESS_LOCAL_WRITE |
                   IBV_ACCESS_REMOTE_WRITE |
                   IBV_ACCESS_REMOTE_READ;
    ring->mr = ibv_reg_mr(pd, ring->mem, ring->total_size, access_flags);
    if (!ring->mr) {
        int err = errno;
        fprintf(stderr, "rnet: recv ring ibv_reg_mr failed: %s\n",
                strerror(err));
        munmap(ring->mem, ring->total_size);
        ring->mem = NULL;
        return err ? err : EIO;
    }

    /* Allocate slot state array */
    ring->slots = calloc(num_slots, sizeof(*ring->slots));
    if (!ring->slots) {
        ibv_dereg_mr(ring->mr);
        ring->mr = NULL;
        munmap(ring->mem, ring->total_size);
        ring->mem = NULL;
        return ENOMEM;
    }

    pthread_mutex_init(&ring->lock, NULL);
    return 0;
}

void rnet_recv_ring_destroy(struct rnet_recv_ring *ring)
{
    if (!ring)
        return;
    pthread_mutex_destroy(&ring->lock);
    free(ring->slots);
    ring->slots = NULL;
    if (ring->mr) {
        ibv_dereg_mr(ring->mr);
        ring->mr = NULL;
    }
    if (ring->mem) {
        munmap(ring->mem, ring->total_size);
        ring->mem = NULL;
    }
}

/*
 * Grant initial credits: mark the first initial_credits slots as
 * GRANTED_TO_SENDER.  The rest stay FREE_LOCAL.
 */
int rnet_recv_ring_grant_initial(struct rnet_recv_ring *ring)
{
    pthread_mutex_lock(&ring->lock);

    for (uint32_t i = 0; i < ring->num_slots; i++) {
        if (i < ring->initial_credits) {
            ring->slots[i].state = SLOT_GRANTED_TO_SENDER;
        } else {
            ring->slots[i].state = SLOT_FREE_LOCAL;
        }
    }
    ring->granted_count = ring->initial_credits;
    ring->free_local_count = ring->num_slots - ring->initial_credits;

    pthread_mutex_unlock(&ring->lock);
    return 0;
}

/* Reset a ring before binding it to a replacement QP. Outstanding WRs belong
 * to the old QP and are gone with that QP; the new peer receives only a fresh
 * initial-credit window. */
int rnet_recv_ring_reset(struct rnet_recv_ring *ring)
{
    if (!ring)
        return EINVAL;

    return rnet_recv_ring_grant_initial(ring);
}

/*
 * Claim a slot that was written by the sender (WRITE_WITH_IMM observed).
 * Transition: GRANTED_TO_SENDER -> WRITTEN.
 * Returns 0 on success, -1 if slot not in expected state.
 */
int rnet_recv_ring_claim_slot(struct rnet_recv_ring *ring, uint32_t slot_id)
{
    if (slot_id >= ring->num_slots)
        return -1;

    pthread_mutex_lock(&ring->lock);

    if (ring->slots[slot_id].state != SLOT_GRANTED_TO_SENDER) {
        fprintf(stderr, "rnet: claim_slot %u in unexpected state %d\n",
                slot_id, ring->slots[slot_id].state);
        pthread_mutex_unlock(&ring->lock);
        return -1;
    }

    ring->slots[slot_id].state = SLOT_WRITTEN;
    ring->granted_count--;

    pthread_mutex_unlock(&ring->lock);
    return 0;
}

/*
 * Release (recycle) a slot after callback completion.
 * Transition: CONSUMED -> GRANTED_TO_SENDER (credit returned to sender).
 * This is called after the credit return SEND has been posted.
 */
int rnet_recv_ring_release_slot(struct rnet_recv_ring *ring, uint32_t slot_id)
{
    if (slot_id >= ring->num_slots)
        return -1;

    pthread_mutex_lock(&ring->lock);

    if (ring->slots[slot_id].state != SLOT_CONSUMED &&
        ring->slots[slot_id].state != SLOT_CREDIT_RETURNING) {
        fprintf(stderr, "rnet: release_slot %u in unexpected state %d\n",
                slot_id, ring->slots[slot_id].state);
        pthread_mutex_unlock(&ring->lock);
        return -1;
    }

    ring->slots[slot_id].state = SLOT_GRANTED_TO_SENDER;
    ring->granted_count++;

    pthread_mutex_unlock(&ring->lock);
    return 0;
}

/*
 * Mark a slot as DELIVERING (callback about to be invoked).
 * Transition: WRITTEN -> DELIVERING.
 */
int rnet_recv_ring_deliver_slot(struct rnet_recv_ring *ring, uint32_t slot_id)
{
    if (slot_id >= ring->num_slots)
        return -1;

    pthread_mutex_lock(&ring->lock);

    if (ring->slots[slot_id].state != SLOT_WRITTEN) {
        pthread_mutex_unlock(&ring->lock);
        return -1;
    }
    ring->slots[slot_id].state = SLOT_DELIVERING;

    pthread_mutex_unlock(&ring->lock);
    return 0;
}

/*
 * Mark a slot as CONSUMED (callback done, ready for credit return).
 * Transition: DELIVERING -> CONSUMED.
 */
int rnet_recv_ring_consume_slot(struct rnet_recv_ring *ring, uint32_t slot_id)
{
    if (slot_id >= ring->num_slots)
        return -1;

    pthread_mutex_lock(&ring->lock);

    if (ring->slots[slot_id].state != SLOT_DELIVERING) {
        pthread_mutex_unlock(&ring->lock);
        return -1;
    }
    ring->slots[slot_id].state = SLOT_CONSUMED;

    pthread_mutex_unlock(&ring->lock);
    return 0;
}

void *rnet_recv_ring_slot_ptr(struct rnet_recv_ring *ring, uint32_t slot_id)
{
    if (!ring || !ring->mem || slot_id >= ring->num_slots)
        return NULL;
    return (char *)ring->mem + (size_t)slot_id * ring->slot_size;
}

/*
 * Post initial batch of recv WRs for WRITE_WITH_IMM notifications.
 * We need enough recv WRs to cover in-flight writes.  Post up to
 * recv_queue_depth, using slot_id 0..N-1 as wr_id identifiers.
 *
 * WR_ID encoding: slot_id in low 16 bits.
 */
int rnet_recv_ring_post_recvs(struct rnet_recv_ring *ring,
                               struct ibv_qp *qp, uint32_t recv_queue_depth)
{
    int count = 0;
    uint32_t to_post = recv_queue_depth;
    if (to_post > ring->num_slots)
        to_post = ring->num_slots;

    for (uint32_t i = 0; i < to_post; i++) {
        struct ibv_sge     sge;
        struct ibv_recv_wr wr, *bad_wr;

        /* Post a zero-length recv — WRITE_WITH_IMM delivers the imm_data
         * without consuming buffer space.  We still need a valid MR for
         * the SGE even with zero length. */
        void *dummy = rnet_recv_ring_slot_ptr(ring, i);

        memset(&sge, 0, sizeof(sge));
        sge.addr   = (uint64_t)(uintptr_t)dummy;
        sge.length = 0;  /* zero-length is fine for IMM */
        sge.lkey   = ring->mr->lkey;

        memset(&wr, 0, sizeof(wr));
        wr.wr_id   = i;         /* slot_id */
        wr.sg_list = &sge;
        wr.num_sge = 1;

        if (ibv_post_recv(qp, &wr, &bad_wr)) {
            fprintf(stderr, "rnet: post_recv failed at slot %u: %s\n",
                    i, strerror(errno));
            break;
        }
        count++;
    }
    ring->recvs_posted = count;
    fprintf(stderr, "rnet: posted %d recv WRs on ring (qp=%u)\n",
            count, qp->qp_num);
    return count;
}

/*
 * Repost a single recv WR after consuming a completion.
 */
int rnet_recv_ring_repost_recv(struct rnet_recv_ring *ring,
                                struct ibv_qp *qp, uint32_t slot_id)
{
    struct ibv_sge     sge;
    struct ibv_recv_wr wr, *bad_wr;
    void *dummy;

    if (slot_id >= ring->num_slots)
        return -1;

    dummy = rnet_recv_ring_slot_ptr(ring, slot_id);

    memset(&sge, 0, sizeof(sge));
    sge.addr   = (uint64_t)(uintptr_t)dummy;
    sge.length = 0;
    sge.lkey   = ring->mr->lkey;

    memset(&wr, 0, sizeof(wr));
    wr.wr_id   = slot_id;
    wr.sg_list = &sge;
    wr.num_sge = 1;

    int ret = ibv_post_recv(qp, &wr, &bad_wr);
    if (ret) {
        fprintf(stderr, "rnet: repost_recv slot %u failed: %s\n",
                slot_id, strerror(ret));
    }
    return ret;
}
