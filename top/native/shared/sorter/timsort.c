#include <sorter/timsort.h>

#include <stdlib.h>
#include <string.h>

/* =========================================================================
 * Constants
 * ========================================================================= */

#define MIN_RUN     32      /* minimum enforced run length                   */
#define GALLOP_WIN   7      /* consecutive one-at-a-time wins before gallop  */
#define MAX_PENDING 1024    /* max pending blocks per sorter                 */

/* =========================================================================
 * Internal types
 * ========================================================================= */

typedef struct {
    size_t base;
    size_t len;
} RunInfo;

typedef struct {
    kv_pair_t *data;
    size_t     n;
    kv_pair_t *scratch;
    size_t     scratch_cap;
    RunInfo    run_stack[85]; /* proven max depth for arrays up to 2^64 elems */
    int        stack_size;
    int        min_gallop;
} TimsortState;

typedef struct {
    kv_pair_t *data;
    size_t     count;
} Block;

struct tim_sorter_t {
    Block     pending[MAX_PENDING];
    int       pending_count;
    kv_pair_t *merged;
    size_t     merged_count;
    kv_pair_t *scratch;
    size_t     scratch_cap;
};

/* =========================================================================
 * Scratch buffer management
 * ========================================================================= */

static int ensure_scratch(TimsortState *ts, size_t needed)
{
    if (needed <= ts->scratch_cap)
        return 0;
    size_t new_cap = ts->scratch_cap ? ts->scratch_cap * 2 : 64;
    if (new_cap < needed) new_cap = needed;
    kv_pair_t *p = (kv_pair_t *)realloc(ts->scratch, new_cap * sizeof(kv_pair_t));
    if (!p) return -1;
    ts->scratch     = p;
    ts->scratch_cap = new_cap;
    return 0;
}

/* =========================================================================
 * Gallop search
 * =========================================================================
 * gallop_right: find the rightmost position where `key` can be inserted in
 *   data[base..base+len) while keeping sorted order (bisect_right semantics).
 *   `hint` is the starting index (relative to base) for the exponential scan.
 *   Returns an offset in [0, len] relative to base.
 *
 * gallop_left: bisect_left semantics (first position where key could insert).
 * ========================================================================= */

static size_t gallop_right(int32_t key, const kv_pair_t *data,
                            size_t base, size_t len, size_t hint)
{
    size_t last_ofs, ofs, max_ofs, tmp;

    if (key >= data[base + hint].key) {
        /* Gallop rightward from hint */
        max_ofs = len - hint;
        last_ofs = 0;
        ofs = 1;
        while (ofs < max_ofs && key >= data[base + hint + ofs].key) {
            last_ofs = ofs;
            ofs = (ofs << 1) + 1;
        }
        if (ofs > max_ofs) ofs = max_ofs;
        last_ofs += hint;
        ofs      += hint;
    } else {
        /* Gallop leftward from hint */
        max_ofs = hint + 1;
        last_ofs = 0;
        ofs = 1;
        while (ofs < max_ofs && key < data[base + hint - ofs].key) {
            last_ofs = ofs;
            ofs = (ofs << 1) + 1;
        }
        if (ofs > max_ofs) ofs = max_ofs;
        tmp      = last_ofs;
        last_ofs = hint - ofs;
        ofs      = hint - tmp;
    }

    /* Binary search in data[base + last_ofs + 1 .. base + ofs] */
    last_ofs++;
    while (last_ofs < ofs) {
        size_t mid = last_ofs + ((ofs - last_ofs) >> 1);
        if (key >= data[base + mid].key)
            last_ofs = mid + 1;
        else
            ofs = mid;
    }
    return ofs;
}

static size_t gallop_left(int32_t key, const kv_pair_t *data,
                           size_t base, size_t len, size_t hint)
{
    size_t last_ofs, ofs, max_ofs, tmp;

    if (key > data[base + hint].key) {
        /* Gallop rightward */
        max_ofs = len - hint;
        last_ofs = 0;
        ofs = 1;
        while (ofs < max_ofs && key > data[base + hint + ofs].key) {
            last_ofs = ofs;
            ofs = (ofs << 1) + 1;
        }
        if (ofs > max_ofs) ofs = max_ofs;
        last_ofs += hint;
        ofs      += hint;
    } else {
        /* Gallop leftward */
        max_ofs = hint + 1;
        last_ofs = 0;
        ofs = 1;
        while (ofs < max_ofs && key <= data[base + hint - ofs].key) {
            last_ofs = ofs;
            ofs = (ofs << 1) + 1;
        }
        if (ofs > max_ofs) ofs = max_ofs;
        tmp      = last_ofs;
        last_ofs = hint - ofs;
        ofs      = hint - tmp;
    }

    last_ofs++;
    while (last_ofs < ofs) {
        size_t mid = last_ofs + ((ofs - last_ofs) >> 1);
        if (key > data[base + mid].key)
            last_ofs = mid + 1;
        else
            ofs = mid;
    }
    return ofs;
}

/* =========================================================================
 * Run detection and binary insertion sort
 * ========================================================================= */

static void reverse_range(kv_pair_t *data, size_t lo, size_t hi)
{
    /* Reverse data[lo..hi) in-place */
    hi--;
    while (lo < hi) {
        kv_pair_t tmp = data[lo];
        data[lo++]    = data[hi];
        data[hi--]    = tmp;
    }
}

static size_t count_run_and_make_ascending(kv_pair_t *data, size_t lo, size_t hi)
{
    size_t run_hi = lo + 1;
    if (run_hi == hi)
        return 1;

    if (data[run_hi].key < data[lo].key) {
        /* Strictly descending run — extend and reverse */
        run_hi++;
        while (run_hi < hi && data[run_hi].key < data[run_hi - 1].key)
            run_hi++;
        reverse_range(data, lo, run_hi);
    } else {
        /* Non-descending run */
        run_hi++;
        while (run_hi < hi && data[run_hi].key >= data[run_hi - 1].key)
            run_hi++;
    }
    return run_hi - lo;
}

static void binary_insertion_sort(kv_pair_t *data, size_t lo, size_t hi, size_t start)
{
    if (start <= lo) start = lo + 1;
    for (size_t i = start; i < hi; i++) {
        kv_pair_t pivot = data[i];
        size_t    left  = lo;
        size_t    right = i;

        /* bisect_right to find insertion point */
        while (left < right) {
            size_t mid = left + ((right - left) >> 1);
            if (pivot.key < data[mid].key)
                right = mid;
            else
                left = mid + 1;
        }
        /* Shift data[left..i) right by one */
        memmove(data + left + 1, data + left, (i - left) * sizeof(kv_pair_t));
        data[left] = pivot;
    }
}

/* =========================================================================
 * min_run_length: compute the minimum run length for n elements.
 * Result is in [MIN_RUN, 2*MIN_RUN) so that n/min_run is near a power of 2.
 * ========================================================================= */

static size_t min_run_length(size_t n)
{
    size_t r = 0;
    while (n >= (size_t)MIN_RUN) {
        r |= (n & 1);
        n >>= 1;
    }
    return n + r;
}

/* =========================================================================
 * Merge operations
 * ========================================================================= */

/*
 * merge_lo: merge data[base1..base1+len1) with data[base2..base2+len2)
 * Precondition: len1 <= len2.  Copies left run into scratch.
 */
static int merge_lo(TimsortState *ts, size_t base1, size_t len1,
                                       size_t base2, size_t len2)
{
    if (ensure_scratch(ts, len1) < 0) return -1;

    kv_pair_t *data    = ts->data;
    kv_pair_t *scratch = ts->scratch;
    memcpy(scratch, data + base1, len1 * sizeof(kv_pair_t));

    size_t cursor1 = 0;        /* scratch (left run) */
    size_t cursor2 = base2;    /* data (right run)   */
    size_t dest    = base1;    /* write position     */
    int    min_gal = ts->min_gallop;

    for (;;) {
        size_t lw1 = 0, lw2 = 0; /* consecutive wins */

        /* One-at-a-time mode */
        do {
            if (scratch[cursor1].key <= data[cursor2].key) {
                data[dest++] = scratch[cursor1++];
                len1--;
                lw1++; lw2 = 0;
            } else {
                data[dest++] = data[cursor2++];
                len2--;
                lw2++; lw1 = 0;
            }
            if (len1 == 0 || len2 == 0) goto done;
        } while (lw1 < (size_t)min_gal && lw2 < (size_t)min_gal);

        /* Gallop mode */
        do {
            size_t k;
            k = gallop_right(data[cursor2].key, scratch, cursor1, len1, 0);
            if (k > 0) {
                memcpy(data + dest, scratch + cursor1, k * sizeof(kv_pair_t));
                dest += k; cursor1 += k; len1 -= k;
            }
            if (len1 == 0) goto done;
            data[dest++] = data[cursor2++];
            len2--;
            if (len2 == 0) goto done;

            k = gallop_left(scratch[cursor1].key, data, cursor2, len2, 0);
            if (k > 0) {
                memmove(data + dest, data + cursor2, k * sizeof(kv_pair_t));
                dest += k; cursor2 += k; len2 -= k;
            }
            if (len2 == 0) goto done;
            data[dest++] = scratch[cursor1++];
            len1--;
            if (len1 == 0) goto done;

            if (min_gal > 1) min_gal--;
        } while (len1 >= (size_t)MIN_RUN || len2 >= (size_t)MIN_RUN);

        min_gal += 2; /* penalise leaving gallop mode */
    }

done:
    ts->min_gallop = min_gal < 1 ? 1 : min_gal;
    if (len1 > 0)
        memcpy(data + dest, scratch + cursor1, len1 * sizeof(kv_pair_t));
    /* len2 remainder is already in place */
    return 0;
}

/*
 * merge_hi: merge data[base1..base1+len1) with data[base2..base2+len2)
 * Precondition: len1 >= len2.  Copies right run into scratch, merges R-to-L.
 */
static int merge_hi(TimsortState *ts, size_t base1, size_t len1,
                                       size_t base2, size_t len2)
{
    if (ensure_scratch(ts, len2) < 0) return -1;

    kv_pair_t *data    = ts->data;
    kv_pair_t *scratch = ts->scratch;
    memcpy(scratch, data + base2, len2 * sizeof(kv_pair_t));

    size_t cursor1 = base1 + len1 - 1; /* right end of left run in data   */
    size_t cursor2 = len2 - 1;          /* right end of right run in scratch */
    size_t dest    = base2 + len2 - 1; /* write position (right-to-left)  */
    int    min_gal = ts->min_gallop;

    for (;;) {
        size_t lw1 = 0, lw2 = 0;

        /* One-at-a-time mode (right to left) */
        do {
            if (scratch[cursor2].key > data[cursor1].key) {
                data[dest--] = scratch[cursor2--];
                len2--;
                lw2++; lw1 = 0;
            } else {
                data[dest--] = data[cursor1--];
                len1--;
                lw1++; lw2 = 0;
            }
            if (len1 == 0 || len2 == 0) goto done;
        } while (lw1 < (size_t)min_gal && lw2 < (size_t)min_gal);

        /* Gallop mode (right to left) */
        do {
            size_t k;
            k = len1 - gallop_right(scratch[cursor2].key, data, base1, len1, len1 - 1);
            if (k > 0) {
                dest    -= k; cursor1 -= k; len1 -= k;
                memmove(data + dest + 1, data + cursor1 + 1, k * sizeof(kv_pair_t));
            }
            if (len1 == 0) goto done;
            data[dest--] = scratch[cursor2--];
            len2--;
            if (len2 == 0) goto done;

            k = len2 - gallop_left(data[cursor1].key, scratch, 0, len2, len2 - 1);
            if (k > 0) {
                dest    -= k; cursor2 -= k; len2 -= k;
                memcpy(data + dest + 1, scratch + cursor2 + 1, k * sizeof(kv_pair_t));
            }
            if (len2 == 0) goto done;
            data[dest--] = data[cursor1--];
            len1--;
            if (len1 == 0) goto done;

            if (min_gal > 1) min_gal--;
        } while (len1 >= (size_t)MIN_RUN || len2 >= (size_t)MIN_RUN);

        min_gal += 2;
    }

done:
    ts->min_gallop = min_gal < 1 ? 1 : min_gal;
    if (len2 > 0)
        memcpy(data + dest - len2 + 1, scratch, len2 * sizeof(kv_pair_t));
    return 0;
}

/* =========================================================================
 * merge_at: merge runs at stack positions i and i+1.
 * Trims the ranges with gallop before dispatching to merge_lo or merge_hi.
 * ========================================================================= */

static int merge_at(TimsortState *ts, int i)
{
    kv_pair_t *data = ts->data;
    size_t base1 = ts->run_stack[i].base;
    size_t len1  = ts->run_stack[i].len;
    size_t base2 = ts->run_stack[i + 1].base;
    size_t len2  = ts->run_stack[i + 1].len;

    /* Save original total for stack update */
    size_t total_len = len1 + len2;

    /* Trim: find where run2[0] sits in run1 — skip that prefix */
    size_t k = gallop_right(data[base2].key, data, base1, len1, 0);
    base1 += k;
    len1  -= k;
    if (len1 == 0) goto merge_done;

    /* Trim: find where run1[last] sits in run2 — skip that suffix */
    len2 = gallop_left(data[base1 + len1 - 1].key, data, base2, len2, len2 - 1);
    if (len2 == 0) goto merge_done;

    if (len1 <= len2) {
        if (merge_lo(ts, base1, len1, base2, len2) < 0) return -1;
    } else {
        if (merge_hi(ts, base1, len1, base2, len2) < 0) return -1;
    }

merge_done:
    /* Replace runs i and i+1 with the merged run */
    ts->run_stack[i].base = ts->run_stack[i].base; /* base1 before trim */
    ts->run_stack[i].len  = total_len;
    ts->stack_size--;
    if (i < ts->stack_size - 1) {
        /* Shift remaining runs down */
        memmove(ts->run_stack + i + 1, ts->run_stack + i + 2,
                (size_t)(ts->stack_size - i - 1) * sizeof(RunInfo));
    }
    return 0;
}

/* =========================================================================
 * merge_collapse: enforce Timsort run-stack invariants.
 *   Invariant A: stack[-3].len > stack[-2].len + stack[-1].len
 *   Invariant B: stack[-2].len > stack[-1].len
 * Also applies the Auger et al. 4-element fix.
 * ========================================================================= */

static int merge_collapse(TimsortState *ts)
{
    while (ts->stack_size > 1) {
        int n = ts->stack_size - 2;

        if (n > 0 &&
            ts->run_stack[n - 1].len <= ts->run_stack[n].len + ts->run_stack[n + 1].len)
        {
            /* 4-run fix: merge smaller neighbour first */
            if (ts->run_stack[n - 1].len < ts->run_stack[n + 1].len)
                n--;
            if (merge_at(ts, n) < 0) return -1;
        } else if (ts->run_stack[n].len <= ts->run_stack[n + 1].len) {
            if (merge_at(ts, n) < 0) return -1;
        } else {
            break; /* invariants satisfied */
        }
    }
    return 0;
}

static int merge_force_collapse(TimsortState *ts)
{
    while (ts->stack_size > 1) {
        int n = ts->stack_size - 2;
        if (n > 0 && ts->run_stack[n - 1].len < ts->run_stack[n + 1].len)
            n--;
        if (merge_at(ts, n) < 0) return -1;
    }
    return 0;
}

/* =========================================================================
 * timsort: sort data[0..n) in-place.
 * scratch / scratch_cap are in/out: grown if needed, written back.
 * ========================================================================= */

static int timsort(kv_pair_t *data, size_t n, kv_pair_t **scratch, size_t *scratch_cap)
{
    if (n < 2) return 0;

    TimsortState ts;
    ts.data        = data;
    ts.n           = n;
    ts.scratch     = *scratch;
    ts.scratch_cap = *scratch_cap;
    ts.stack_size  = 0;
    ts.min_gallop  = GALLOP_WIN;

    size_t mr = min_run_length(n);
    size_t lo = 0;

    while (lo < n) {
        size_t run_len = count_run_and_make_ascending(data, lo, n);

        if (run_len < mr) {
            size_t force = n - lo < mr ? n - lo : mr;
            binary_insertion_sort(data, lo, lo + force, lo + run_len);
            run_len = force;
        }

        ts.run_stack[ts.stack_size].base = lo;
        ts.run_stack[ts.stack_size].len  = run_len;
        ts.stack_size++;

        if (merge_collapse(&ts) < 0) goto fail;

        lo += run_len;
    }

    if (merge_force_collapse(&ts) < 0) goto fail;

    *scratch     = ts.scratch;
    *scratch_cap = ts.scratch_cap;
    return 0;

fail:
    *scratch     = ts.scratch;
    *scratch_cap = ts.scratch_cap;
    return -1;
}

/* =========================================================================
 * K-way merge using a binary min-heap
 * ========================================================================= */

typedef struct {
    int32_t key;
    size_t  block; /* which block this element comes from */
    size_t  idx;   /* next index to consume within that block */
} HeapNode;

static void heap_sift_down(HeapNode *h, size_t n, size_t i)
{
    for (;;) {
        size_t smallest = i;
        size_t left     = 2 * i + 1;
        size_t right    = 2 * i + 2;
        if (left  < n && (h[left].key  < h[smallest].key ||
            (h[left].key  == h[smallest].key && h[left].block  < h[smallest].block)))
            smallest = left;
        if (right < n && (h[right].key < h[smallest].key ||
            (h[right].key == h[smallest].key && h[right].block < h[smallest].block)))
            smallest = right;
        if (smallest == i) break;
        HeapNode tmp  = h[i];
        h[i]          = h[smallest];
        h[smallest]   = tmp;
        i             = smallest;
    }
}

/* Build a min-heap from an unordered array of n nodes. */
static void heapify(HeapNode *h, size_t n)
{
    if (n <= 1) return;
    for (size_t i = n / 2; i-- > 0;)
        heap_sift_down(h, n, i);
}

/*
 * kway_merge: merge `nblocks` sorted blocks into a single output array.
 * blocks[i].data is the i-th sorted block of blocks[i].count elements.
 * Returns a newly malloc'd array of *out_count elements, or NULL on failure.
 * Stability: ties broken by block index (lower = earlier).
 */
static kv_pair_t *kway_merge(Block *blocks, size_t nblocks, size_t *out_count)
{
    /* Count total */
    size_t total = 0;
    for (size_t i = 0; i < nblocks; i++) total += blocks[i].count;
    *out_count = total;
    if (total == 0) return NULL;

    kv_pair_t *out = (kv_pair_t *)malloc(total * sizeof(kv_pair_t));
    if (!out) return NULL;

    HeapNode *heap = (HeapNode *)malloc(nblocks * sizeof(HeapNode));
    if (!heap) { free(out); return NULL; }

    size_t heap_size = 0;
    for (size_t i = 0; i < nblocks; i++) {
        if (blocks[i].count > 0) {
            heap[heap_size].key   = blocks[i].data[0].key;
            heap[heap_size].block = i;
            heap[heap_size].idx   = 0;
            heap_size++;
        }
    }
    heapify(heap, heap_size);

    size_t dest = 0;
    while (heap_size > 0) {
        HeapNode top  = heap[0];
        out[dest++]   = blocks[top.block].data[top.idx];
        top.idx++;
        if (top.idx < blocks[top.block].count) {
            top.key = blocks[top.block].data[top.idx].key;
            heap[0] = top;
            heap_sift_down(heap, heap_size, 0);
        } else {
            heap[0] = heap[--heap_size];
            if (heap_size > 0)
                heap_sift_down(heap, heap_size, 0);
        }
    }

    free(heap);
    return out;
}

/* =========================================================================
 * Sorter state machine
 * ========================================================================= */

tim_sorter_t *sorter_create(void)
{
    return (tim_sorter_t *)calloc(1, sizeof(tim_sorter_t));
}

int sorter_sort_block(kv_pair_t *data, size_t count)
{
    kv_pair_t *scratch = NULL;
    size_t scratch_cap = 0;
    int ret;

    if (count < 2) return 0;
    if (!data) return -1;

    ret = timsort(data, count, &scratch, &scratch_cap);
    free(scratch);
    return ret;
}

void sorter_destroy(tim_sorter_t *s)
{
    if (!s) return;
    for (int i = 0; i < s->pending_count; i++)
        free(s->pending[i].data);
    free(s->merged);
    free(s->scratch);
    free(s);
}

int sorter_submit(tim_sorter_t *s, const kv_pair_t *data, size_t count)
{
    if (count == 0) return 0;
    if (!s || !data) return -1;
    if (s->pending_count >= MAX_PENDING) return -1;

    kv_pair_t *buf = (kv_pair_t *)malloc(count * sizeof(kv_pair_t));
    if (!buf) return -1;
    memcpy(buf, data, count * sizeof(kv_pair_t));

    if (timsort(buf, count, &s->scratch, &s->scratch_cap) < 0) {
        free(buf);
        return -1;
    }

    s->pending[s->pending_count].data  = buf;
    s->pending[s->pending_count].count = count;
    s->pending_count++;
    return 0;
}

int sorter_submit_sorted(tim_sorter_t *s, const kv_pair_t *data, size_t count)
{
    kv_pair_t *buf;

    if (!s) return -1;
    if (count == 0) return 0;
    if (!data) return -1;
    if (s->pending_count >= MAX_PENDING) return -1;

    buf = (kv_pair_t *)malloc(count * sizeof(kv_pair_t));
    if (!buf) return -1;
    memcpy(buf, data, count * sizeof(kv_pair_t));

    s->pending[s->pending_count].data = buf;
    s->pending[s->pending_count].count = count;
    s->pending_count++;
    return 0;
}

/* Build the effective block list for a merge operation.
 * Slot 0 (if any): the prior merged result.
 * Slots 1..pending_count: the pending sorted blocks.
 * Writes block pointers into `blocks` array (must have capacity nblocks).
 */
static size_t build_block_list(tim_sorter_t *s, Block *blocks)
{
    size_t n = 0;
    if (s->merged && s->merged_count > 0) {
        blocks[n].data  = s->merged;
        blocks[n].count = s->merged_count;
        n++;
    }
    for (int i = 0; i < s->pending_count; i++) {
        blocks[n] = s->pending[i];
        n++;
    }
    return n;
}

void sorter_merge_intermediate(tim_sorter_t *s)
{
    if (!s) return;

    size_t nblocks = (size_t)(s->pending_count) + (s->merged ? 1 : 0);
    if (nblocks == 0) return;

    Block *blocks = (Block *)malloc(nblocks * sizeof(Block));
    if (!blocks) return; /* allocation failure: keep state unchanged */

    size_t actual_n = build_block_list(s, blocks);
    size_t total    = 0;
    kv_pair_t *out  = kway_merge(blocks, actual_n, &total);

    free(blocks);

    if (!out && total > 0) return; /* allocation failure */

    /* Free old buffers */
    for (int i = 0; i < s->pending_count; i++)
        free(s->pending[i].data);
    free(s->merged);

    s->pending_count = 0;
    s->merged        = out;
    s->merged_count  = total;
}

kv_pair_t *sorter_merge_final(tim_sorter_t *s, size_t *out_count)
{
    if (out_count) *out_count = 0;
    if (!s) return NULL;

    size_t nblocks = (size_t)(s->pending_count) + (s->merged ? 1 : 0);
    if (nblocks == 0) {
        /* Reset and return NULL */
        free(s->scratch);
        memset(s, 0, sizeof(tim_sorter_t));
        return NULL;
    }

    Block *blocks = (Block *)malloc(nblocks * sizeof(Block));
    if (!blocks) return NULL;

    size_t actual_n = build_block_list(s, blocks);
    size_t total    = 0;
    kv_pair_t *out  = kway_merge(blocks, actual_n, &total);

    free(blocks);

    /* Free all internal buffers regardless of kway_merge result */
    for (int i = 0; i < s->pending_count; i++)
        free(s->pending[i].data);
    free(s->merged);
    free(s->scratch);

    /* Reset to initial state */
    memset(s, 0, sizeof(tim_sorter_t));

    if (out_count) *out_count = total;
    return out; /* caller owns this */
}
