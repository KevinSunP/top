#ifndef ATOMIC_CMS_H
#define ATOMIC_CMS_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * atomic_cms — lock-free Count-Min Sketch for shared use across threads.
 *
 * All operations are safe to call concurrently from multiple threads with no
 * external synchronisation.  The implementation uses C11 stdatomic per-cell
 * CAS loops so it is lock-free on any Linux-supported architecture (x86-64,
 * AArch64, RISC-V, …) where uint8_t is natively lock-free.
 *
 * Aging policy
 * ------------
 * Counter halving (aging) is triggered internally: whichever thread makes the
 * N-th call to atomic_cms_increment (where N is a multiple of aging_interval)
 * performs one aging pass over all cells.  The aging pass itself uses CAS, so
 * concurrent increments are never silently lost — a cell being incremented
 * concurrently will be retried and its new value will be halved, not dropped.
 *
 * Because aging is driven by total increment count across all callers, sharing
 * one CMS across multiple aggregators produces more frequent aging than a
 * private CMS would.  Tune aging_interval accordingly (scale it up linearly
 * with the number of aggregators sharing the sketch).
 */

typedef struct atomic_cms atomic_cms_t;

/*
 * Create a thread-safe Count-Min Sketch.
 *
 * @param depth           Number of hash rows (2 is usually sufficient for
 *                        relative hotness comparison; 3 for higher accuracy).
 * @param width           Number of counter columns per row.  Larger reduces
 *                        overestimation error (error ≈ total_increments / width).
 * @param aging_interval  Halve all counters every N actual atomic_cms_increment
 *                        calls; 0 disables aging.
 * @return  Opaque handle, or NULL on allocation failure.
 */
atomic_cms_t *atomic_cms_create(int depth, int width, int aging_interval);

/* Free all resources.  Must not be called while any thread is still using it. */
void atomic_cms_destroy(atomic_cms_t *cms);

/*
 * Increment the frequency estimate for key.
 *
 * Thread-safe.  Uses per-cell CAS loops for saturating increment; triggers
 * aging internally when the global increment count crosses a multiple of
 * aging_interval.
 */
void atomic_cms_increment(atomic_cms_t *cms, int key);

/*
 * Return the minimum-cell frequency estimate for key.
 *
 * Thread-safe.  Uses relaxed atomic loads — sufficient for relative hotness
 * comparison (the only guarantee needed for eviction decisions).
 */
uint8_t atomic_cms_estimate(const atomic_cms_t *cms, int key);

#ifdef __cplusplus
}
#endif

#endif /* ATOMIC_CMS_H */
