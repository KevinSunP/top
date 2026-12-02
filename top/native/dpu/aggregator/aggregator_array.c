#include <aggregator/aggregator_array.h>

#include <stdint.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>

#include <aggregator/hashmap_aggregator.h>
#include <aggregator/array_aggregator.h>
#include <aggregator/array_aggregator_shared.h>
#include <aggregator/atomic_cms.h>

/* =========================================================================
 * Memory-accounting mirrors
 *
 * These mirror the private layouts of the three aggregator implementations
 * so that aggregator_array_init can compute correctly-sized parameters from
 * a raw byte budget (use_auto_size mode).  They must be kept in sync with
 * the corresponding .c files whenever those internal structs change.
 * ========================================================================= */

/* hashmap_aggregator internal types */
typedef struct _aam_hentry { int key; int val; struct _aam_hentry *next; }
    aam_hentry_t;
typedef struct {
    int  num_buckets; int  max_entries; int  count;
    int  (*reduce_fn)(int, int);
    aam_hentry_t **buckets;
    pthread_mutex_t lock;
} aam_hm_t;

/* array_aggregator internal types */
typedef struct { int key; int val; bool occupied; } aam_slot_t;
typedef struct { int depth; int width; uint8_t *counters; } aam_cms_hdr_t;
typedef struct {
    int resident_count;
    int  table_size; aam_slot_t *table; aam_cms_hdr_t *cms;
    int  aging_interval; int  estimate_interval;
    int  (*reduce_fn)(int, int); int  insert_count; int  cms_update_count;
    pthread_mutex_t lock;
} aam_arr_t;

/* array_aggregator_shared internal types */
typedef struct {
    int resident_count;
    int  table_size; aam_slot_t *table; void *cms;
    int  estimate_interval; int  cms_update_count;
    int  (*reduce_fn)(int, int);
    pthread_mutex_t lock;
} aam_arr_shared_t;

/* atomic_cms header is 3 ints + ptr + atomic_uint ≈ 32 bytes on 64-bit. */
#define AAM_ATOMIC_CMS_HDR_SIZE  32u

/* Memory footprint estimates */
#define AAM_HM_MEM(buckets, entries) \
    (sizeof(aam_hm_t) \
     + (size_t)(buckets) * sizeof(aam_hentry_t *) \
     + (size_t)(entries) * sizeof(aam_hentry_t))

#define AAM_ARR_MEM(tsz) \
    (sizeof(aam_arr_t) + (size_t)(tsz) * sizeof(aam_slot_t))

#define AAM_CMS_MEM(d, w) \
    (sizeof(aam_cms_hdr_t) + (size_t)(d) * (size_t)(w))

#define AAM_SHARED_ARR_MEM(tsz) \
    (sizeof(aam_arr_shared_t) + (size_t)(tsz) * sizeof(aam_slot_t))

#define AAM_ATOMIC_CMS_MEM(d, w) \
    (AAM_ATOMIC_CMS_HDR_SIZE + (size_t)(d) * (size_t)(w))

/* =========================================================================
 * Auto-size helpers
 * ========================================================================= */

static int aam_is_prime(unsigned int n)
{
    if (n < 2) return 0;
    if (n < 4) return 1;
    if (n % 2 == 0 || n % 3 == 0) return 0;
    for (unsigned int i = 6; i * i <= n; i += 6) {
        if (n % (i - 1) == 0 || n % (i + 1) == 0) return 0;
    }
    return 1;
}

/* Largest prime <= n (returns 2 when n < 2). */
static unsigned int aam_prev_prime(unsigned int n)
{
    if (n < 2) return 2;
    while (!aam_is_prime(n)) n--;
    return n;
}

static double aam_hm_bucket_ratio(const aggregator_array_config_t *cfg)
{
    return (cfg->hm_bucket_ratio > 0.0) ? cfg->hm_bucket_ratio : 2.0;
}

/*
 * Fill the capacity fields of *cfg from cfg->max_aggregator_size.
 * Only called when cfg->use_auto_size != 0.
 */
static void aam_compute_auto_sizes(aggregator_array_config_t *cfg)
{
    unsigned int budget = (unsigned int)cfg->max_aggregator_size;

    switch (cfg->type) {

    case AGGR_HASHMAP_UNLIMITED:
    case AGGR_HASHMAP_STABLE:
    case AGGR_HASHMAP_FLUSH: {
        /* Target buckets ~= hm_bucket_ratio * entries. */
        size_t hm_oh = sizeof(aam_hm_t);
        double bucket_ratio = aam_hm_bucket_ratio(cfg);
        double bytes_per_entry =
            sizeof(aam_hentry_t) + bucket_ratio * (double)sizeof(aam_hentry_t *);
        unsigned int e_raw = 1u;

        if (budget > (unsigned int)hm_oh && bytes_per_entry > 0.0) {
            e_raw = (unsigned int)((budget - (unsigned int)hm_oh) / bytes_per_entry);
            if (e_raw < 1u) e_raw = 1u;
        }

        cfg->hm_max_entries = (int)aam_prev_prime(e_raw);
        {
            unsigned int b_raw = (unsigned int)(bucket_ratio * (double)cfg->hm_max_entries);
            if (b_raw < 2u) b_raw = 2u;
            cfg->hm_num_buckets = (int)aam_prev_prime(b_raw);
        }
        break;
    }

    case AGGR_ARRAY_FIFO: {
        size_t d_oh = sizeof(aam_arr_t);
        unsigned int raw = (budget > (unsigned int)d_oh)
            ? (unsigned int)((budget - d_oh) / sizeof(aam_slot_t))
            : 2u;
        cfg->arr_table_size = (int)aam_prev_prime(raw);
        break;
    }

    case AGGR_ARRAY_CMS: {
        /* Split budget between table and CMS.
         * cms_depth is fixed to 2 (matching benchmark_mt.c convention). */
        size_t e_oh = sizeof(aam_arr_t) + sizeof(aam_cms_hdr_t);
        if (budget > (unsigned int)e_oh) {
            unsigned int avail  = budget - (unsigned int)e_oh;
            unsigned int cms_b  = (unsigned int)(avail * cfg->auto_cms_ratio);
            unsigned int tbl_b  = avail - cms_b;
            cfg->cms_depth      = 2;
            cfg->cms_width      = (int)(cms_b / 2u);   /* / cms_depth */
            if (cfg->cms_width  < 1) cfg->cms_width = 1;
            cfg->arr_table_size = (int)aam_prev_prime(
                tbl_b / (unsigned int)sizeof(aam_slot_t));
        } else {
            cfg->cms_depth      = 2;
            cfg->cms_width      = 1;
            cfg->arr_table_size = 2;
        }
        break;
    }

    case AGGR_ARRAY_GLOBAL_CMS: {
        /* Same table-size formula as FIFO (D).
         * Global CMS dimensions (gcms_*) remain user-specified. */
        size_t f_oh = sizeof(aam_arr_shared_t);
        unsigned int raw = (budget > (unsigned int)f_oh)
            ? (unsigned int)((budget - f_oh) / sizeof(aam_slot_t))
            : 2u;
        cfg->arr_table_size = (int)aam_prev_prime(raw);
        break;
    }

    } /* switch */
}

/* =========================================================================
 * Internal structure
 * ========================================================================= */

struct aggregator_array {
    aggregator_array_config_t cfg;
    int nrows;
    int ncols;
    void **cells;        /* flat [nrows * ncols] pointers to aggregators     */
    pthread_mutex_t *cell_locks; /* flat [nrows * ncols] per-cell operation lock */
    atomic_cms_t **gcms; /* shared atomic CMS instance(s) for GLOBAL_CMS only */
    int gcms_count;
};

static void aam_destroy_global_cms_array(aggregator_array_t *arr)
{
    if (!arr || !arr->gcms) return;
    for (int i = 0; i < arr->gcms_count; i++) {
        atomic_cms_destroy(arr->gcms[i]);
    }
    free(arr->gcms);
    arr->gcms = NULL;
    arr->gcms_count = 0;
}

/* =========================================================================
 * (1) Initialization
 * ========================================================================= */

aggregator_array_t *aggregator_array_init(const aggregator_array_config_t *cfg)
{
    if (!cfg) return NULL;

    aggregator_array_t *arr =
        (aggregator_array_t *)malloc(sizeof(aggregator_array_t));
    if (!arr) return NULL;

    arr->cfg   = *cfg;
    arr->nrows = (cfg->nrows > 0) ? cfg->nrows : 1;
    arr->ncols = (cfg->ncols > 0) ? cfg->ncols : 1;
    arr->cell_locks = NULL;
    arr->gcms  = NULL;
    arr->gcms_count = 0;

    /* Resolve auto-size fields before any cell is allocated. */
    if (arr->cfg.use_auto_size)
        aam_compute_auto_sizes(&arr->cfg);

    int total = arr->nrows * arr->ncols;
    arr->cells = (void **)calloc((size_t)total, sizeof(void *));
    if (!arr->cells) {
        free(arr);
        return NULL;
    }

    arr->cell_locks = (pthread_mutex_t *)calloc((size_t)total, sizeof(pthread_mutex_t));
    if (!arr->cell_locks) {
        free(arr->cells);
        free(arr);
        return NULL;
    }
    for (int i = 0; i < total; i++) {
        pthread_mutex_init(&arr->cell_locks[i], NULL);
    }

    /*
     * From this point on use &arr->cfg, not cfg.  When use_auto_size is set,
     * aam_compute_auto_sizes has already patched arr->cfg with the computed
     * sizes; the original cfg (which is const and caller-owned) still holds
     * the unresolved zeroes.
     */
    const aggregator_array_config_t *c = &arr->cfg;

    /* For GLOBAL_CMS, create the shared CMS instance(s) first. */
    if (c->type == AGGR_ARRAY_GLOBAL_CMS) {
        int gcms_count = c->gcms_split_by_rid ? arr->ncols : 1;
        int gcms_width = c->gcms_width;

        if (c->gcms_split_by_rid) {
            if (gcms_width <= 0 || arr->ncols <= 0
                || gcms_width < arr->ncols
                || (gcms_width % arr->ncols) != 0) {
                for (int i = 0; i < total; i++) {
                    pthread_mutex_destroy(&arr->cell_locks[i]);
                }
                free(arr->cell_locks);
                free(arr->cells);
                free(arr);
                return NULL;
            }
            gcms_width /= arr->ncols;
        }

        arr->gcms = (atomic_cms_t **)calloc((size_t)gcms_count,
                                            sizeof(atomic_cms_t *));
        arr->gcms_count = gcms_count;
        if (!arr->gcms) {
            for (int i = 0; i < total; i++) {
                pthread_mutex_destroy(&arr->cell_locks[i]);
            }
            free(arr->cell_locks);
            free(arr->cells);
            free(arr);
            return NULL;
        }

        for (int i = 0; i < gcms_count; i++) {
            arr->gcms[i] = atomic_cms_create(c->gcms_depth, gcms_width,
                                             c->gcms_aging_interval);
            if (!arr->gcms[i]) {
                aam_destroy_global_cms_array(arr);
                for (int j = 0; j < total; j++) {
                    pthread_mutex_destroy(&arr->cell_locks[j]);
                }
                free(arr->cell_locks);
                free(arr->cells);
                free(arr);
                return NULL;
            }
        }
    }

    /* Initialise each cell. */
    for (int i = 0; i < total; i++) {
        int col = i % arr->ncols;
        switch (c->type) {
        case AGGR_HASHMAP_UNLIMITED:
            arr->cells[i] = hashmap_aggregator_init(
                c->hm_num_buckets, 0, c->reduce_fn);
            break;
        case AGGR_HASHMAP_STABLE:
        case AGGR_HASHMAP_FLUSH:
            arr->cells[i] = hashmap_aggregator_init(
                c->hm_num_buckets, c->hm_max_entries, c->reduce_fn);
            break;
        case AGGR_ARRAY_FIFO:
            arr->cells[i] = array_aggregator_init(
                c->arr_table_size, 0, 0, 0, c->reduce_fn, 0, 1);
            break;
        case AGGR_ARRAY_CMS:
            arr->cells[i] = array_aggregator_init(
                c->arr_table_size,
                c->cms_depth, c->cms_width, c->cms_aging_interval,
                c->reduce_fn, 1, c->cms_estimate_interval);
            break;
        case AGGR_ARRAY_GLOBAL_CMS:
            arr->cells[i] = array_aggregator_shared_init(
                c->arr_table_size, c->reduce_fn,
                arr->gcms[c->gcms_split_by_rid ? col : 0],
                c->gcms_estimate_interval);
            break;
        }

        if (!arr->cells[i]) {
            /* Allocation failed: tear down everything initialised so far. */
            for (int j = 0; j < i; j++) {
                if (!arr->cells[j]) continue;
                switch (c->type) {
                case AGGR_HASHMAP_UNLIMITED:
                case AGGR_HASHMAP_STABLE:
                case AGGR_HASHMAP_FLUSH:
                    hashmap_aggregator_destroy(
                        (hashmap_aggregator_t *)arr->cells[j]);
                    break;
                case AGGR_ARRAY_FIFO:
                case AGGR_ARRAY_CMS:
                    array_aggregator_destroy(
                        (array_aggregator_t *)arr->cells[j]);
                    break;
                case AGGR_ARRAY_GLOBAL_CMS:
                    array_aggregator_shared_destroy(
                        (array_aggregator_shared_t *)arr->cells[j]);
                    break;
                }
            }
            aam_destroy_global_cms_array(arr);
            for (int k = 0; k < total; k++) {
                pthread_mutex_destroy(&arr->cell_locks[k]);
            }
            free(arr->cell_locks);
            free(arr->cells);
            free(arr);
            return NULL;
        }
    }

    return arr;
}

/* =========================================================================
 * (2) Data insertion
 * ========================================================================= */

int aggregator_array_insert(aggregator_array_t *arr, int row, int col,
                             kv_pair_t *base, int n, double ratio)
{
    return aggregator_array_insert_observed(arr, row, col, base, n, ratio, NULL);
}

static int cell_size(aggregator_array_t *arr, void *cell)
{
    switch (arr->cfg.type) {
    case AGGR_HASHMAP_UNLIMITED:
    case AGGR_HASHMAP_STABLE:
    case AGGR_HASHMAP_FLUSH:
        return hashmap_aggregator_size(cell);
    case AGGR_ARRAY_FIFO:
    case AGGR_ARRAY_CMS:
        return array_aggregator_size(cell);
    case AGGR_ARRAY_GLOBAL_CMS:
        return array_aggregator_shared_size(cell);
    }
    return 0;
}

int aggregator_array_insert_observed(aggregator_array_t *arr, int row, int col,
    kv_pair_t *base, int n, double ratio, aggregator_observation_t *observation)
{
    int do_distinct;
    int cell_idx;
    int before = 0;

    if (observation) memset(observation, 0, sizeof(*observation));

    if (!arr || !base || n <= 0) return 0;
    if (row < 0 || row >= arr->nrows || col < 0 || col >= arr->ncols) return 0;
    do_distinct = (arr->cfg.op_mode == AGGR_OP_DISTINCT);
    cell_idx = row * arr->ncols + col;

    int compute_count = (int)(ratio * (double)n);
    if (compute_count < 0) compute_count = 0;
    if (compute_count > n) compute_count = n;
    int ratio_rejected = n - compute_count;

    /* Nothing to process: all n pairs are ratio-rejected and already in
     * place at base[0..n-1]. */
    if (compute_count == 0)
        return n;

    /* Worst-case: every processed pair is rejected/evicted back to caller.
     * For FLUSH the total flushed across all intermediate dumps is bounded
     * by compute_count (each input contributes at most one slot ever). */
    kv_pair_t *temp = (kv_pair_t *)malloc(
        (size_t)compute_count * sizeof(kv_pair_t));
    if (!temp) return n;   /* OOM: conservatively treat all as rejected */

    int rejected = 0;
    void *cell = arr->cells[cell_idx];

    pthread_mutex_lock(&arr->cell_locks[cell_idx]);
    if (observation) before = cell_size(arr, cell);

    switch (arr->cfg.type) {

    /* ------------------------------------------------------------------ */
    /* A — unlimited hashmap: never rejects                               */
    /* ------------------------------------------------------------------ */
    case AGGR_HASHMAP_UNLIMITED: {
        hashmap_aggregator_t *hm = (hashmap_aggregator_t *)cell;
        for (int i = 0; i < compute_count; i++) {
            kv_pair_t rv = (do_distinct
                ? hashmap_aggregator_distinct(hm, base[i].key, base[i].val)
                : hashmap_aggregator_reduce(hm, base[i].key, base[i].val));
            if (rv.key >= 0) temp[rejected++] = rv;
        }
        break;
    }

    /* ------------------------------------------------------------------ */
    /* B — stable hashmap: reject new keys when full                      */
    /* rv.key >= 0 means the pair was rejected (new key, table was full). */
    /* rv.key == -1 means accepted (new insert or in-place update).       */
    /* ------------------------------------------------------------------ */
    case AGGR_HASHMAP_STABLE: {
        hashmap_aggregator_t *hm = (hashmap_aggregator_t *)cell;
        for (int i = 0; i < compute_count; i++) {
            kv_pair_t rv =
                do_distinct
                ? hashmap_aggregator_distinct(hm, base[i].key, base[i].val)
                : hashmap_aggregator_reduce(hm, base[i].key, base[i].val);
            if (rv.key >= 0)
                temp[rejected++] = rv;
        }
        break;
    }

    /* ------------------------------------------------------------------ */
    /* C — flush hashmap: dump-and-swap when full                         */
    /* Intermediate flush output is returned as "rejected" so the caller  */
    /* can forward it downstream, consistent with the other types.        */
    /* ------------------------------------------------------------------ */
    case AGGR_HASHMAP_FLUSH: {
        hashmap_aggregator_t *hm = (hashmap_aggregator_t *)cell;
        for (int i = 0; i < compute_count; i++) {
            kv_pair_t rv =
                do_distinct
                ? hashmap_aggregator_distinct(hm, base[i].key, base[i].val)
                : hashmap_aggregator_reduce(hm, base[i].key, base[i].val);
            if (rv.key >= 0) {
                int space = compute_count - rejected;
                int flushed = hashmap_aggregator_dump_and_delete(
                    hm, temp + rejected, (size_t)space);
                rejected += flushed;
                rv =
                    do_distinct
                    ? hashmap_aggregator_distinct(hm, base[i].key, base[i].val)
                    : hashmap_aggregator_reduce(hm, base[i].key, base[i].val);
                if (rv.key >= 0)
                    temp[rejected++] = rv;
            }
        }
        break;
    }

    /* ------------------------------------------------------------------ */
    /* D — array FIFO: evicted pair returned when rv.key >= 0             */
    /* ------------------------------------------------------------------ */
    case AGGR_ARRAY_FIFO: {
        array_aggregator_t *aa = (array_aggregator_t *)cell;
        for (int i = 0; i < compute_count; i++) {
            kv_pair_t rv =
                do_distinct
                ? array_aggregator_distinct(aa, base[i].key, base[i].val)
                : array_aggregator_reduce(aa, base[i].key, base[i].val);
            if (rv.key >= 0)
                temp[rejected++] = rv;
        }
        break;
    }

    /* ------------------------------------------------------------------ */
    /* E — array with private CMS: evicted pair returned when rv.key >= 0 */
    /* ------------------------------------------------------------------ */
    case AGGR_ARRAY_CMS: {
        array_aggregator_t *aa = (array_aggregator_t *)cell;
        for (int i = 0; i < compute_count; i++) {
            kv_pair_t rv =
                do_distinct
                ? array_aggregator_distinct_with_eviction(aa, base[i].key,
                                                          base[i].val)
                : array_aggregator_reduce_with_eviction(aa, base[i].key,
                                                        base[i].val);
            if (rv.key >= 0)
                temp[rejected++] = rv;
        }
        break;
    }

    /* ------------------------------------------------------------------ */
    /* F — array with shared atomic CMS                                   */
    /* ------------------------------------------------------------------ */
    case AGGR_ARRAY_GLOBAL_CMS: {
        array_aggregator_shared_t *as =
            (array_aggregator_shared_t *)cell;
        for (int i = 0; i < compute_count; i++) {
            kv_pair_t rv =
                do_distinct
                ? array_aggregator_shared_distinct_with_eviction(
                    as, base[i].key, base[i].val)
                : array_aggregator_shared_reduce_with_eviction(
                    as, base[i].key, base[i].val);
            if (rv.key >= 0)
                temp[rejected++] = rv;
        }
        break;
    }

    } /* switch */

    /*
     * Pack the output buffer in-place at base[0..]:
     *
     *   base[0 .. rejected-1]                  ← aggregator-rejected pairs
     *   base[rejected .. rejected+ratio_rej-1]  ← ratio-rejected pairs
     *
     * The ratio-rejected pairs already sit at base[compute_count..n-1].
     * Move them first (memmove handles overlap), then copy temp over the
     * front.  Since rejected ≤ compute_count the regions never collide.
     */
    memmove(base + rejected, base + compute_count,
            (size_t)ratio_rejected * sizeof(kv_pair_t));
    memcpy(base, temp, (size_t)rejected * sizeof(kv_pair_t));

    if (observation) {
        observation->resident_delta = cell_size(arr, cell) - before;
        observation->eliminated = compute_count - rejected -
            observation->resident_delta;
    }
    pthread_mutex_unlock(&arr->cell_locks[cell_idx]);
    free(temp);
    return rejected + ratio_rejected;
}

/* =========================================================================
 * (3) Dump
 * ========================================================================= */

int aggregator_array_dump(aggregator_array_t *arr, int row, int col,
                          kv_pair_t *buf, int size)
{
    int dumped;
    int cell_idx;

    if (!arr || !buf || size <= 0) return 0;
    if (row < 0 || row >= arr->nrows || col < 0 || col >= arr->ncols) return 0;
    cell_idx = row * arr->ncols + col;

    void *cell = arr->cells[cell_idx];
    if (!cell) return 0;

    pthread_mutex_lock(&arr->cell_locks[cell_idx]);
    switch (arr->cfg.type) {
    case AGGR_HASHMAP_UNLIMITED:
    case AGGR_HASHMAP_STABLE:
    case AGGR_HASHMAP_FLUSH:
        dumped = hashmap_aggregator_dump_and_delete(
            (hashmap_aggregator_t *)cell, buf, (size_t)size);
        break;
    case AGGR_ARRAY_FIFO:
    case AGGR_ARRAY_CMS:
        dumped = array_aggregator_dump_and_delete(
            (array_aggregator_t *)cell, buf, (size_t)size);
        break;
    case AGGR_ARRAY_GLOBAL_CMS:
        dumped = array_aggregator_shared_dump_and_delete(
            (array_aggregator_shared_t *)cell, buf, (size_t)size);
        break;
    default:
        dumped = 0;
        break;
    }
    pthread_mutex_unlock(&arr->cell_locks[cell_idx]);
    return dumped;
}

int aggregator_array_is_empty(aggregator_array_t *arr, int row, int col)
{
    int empty;
    int cell_idx;

    if (!arr) return 1;
    if (row < 0 || row >= arr->nrows || col < 0 || col >= arr->ncols) return 1;
    cell_idx = row * arr->ncols + col;

    void *cell = arr->cells[cell_idx];
    if (!cell) return 1;

    pthread_mutex_lock(&arr->cell_locks[cell_idx]);
    switch (arr->cfg.type) {
    case AGGR_HASHMAP_UNLIMITED:
    case AGGR_HASHMAP_STABLE:
    case AGGR_HASHMAP_FLUSH:
        empty = hashmap_aggregator_is_empty((hashmap_aggregator_t *)cell);
        break;
    case AGGR_ARRAY_FIFO:
    case AGGR_ARRAY_CMS:
        empty = array_aggregator_is_empty((array_aggregator_t *)cell);
        break;
    case AGGR_ARRAY_GLOBAL_CMS:
        empty = array_aggregator_shared_is_empty(
            (array_aggregator_shared_t *)cell);
        break;
    default:
        empty = 1;
        break;
    }
    pthread_mutex_unlock(&arr->cell_locks[cell_idx]);
    return empty;
}

/* =========================================================================
 * (4) Deletion
 * ========================================================================= */

void aggregator_array_destroy(aggregator_array_t **arr_ptr)
{
    if (!arr_ptr || !*arr_ptr) return;
    aggregator_array_t *arr = *arr_ptr;

    int total = arr->nrows * arr->ncols;
    for (int i = 0; i < total; i++) {
        pthread_mutex_destroy(&arr->cell_locks[i]);
        if (!arr->cells[i]) continue;
        switch (arr->cfg.type) {
        case AGGR_HASHMAP_UNLIMITED:
        case AGGR_HASHMAP_STABLE:
        case AGGR_HASHMAP_FLUSH:
            hashmap_aggregator_destroy(
                (hashmap_aggregator_t *)arr->cells[i]);
            break;
        case AGGR_ARRAY_FIFO:
        case AGGR_ARRAY_CMS:
            array_aggregator_destroy(
                (array_aggregator_t *)arr->cells[i]);
            break;
        case AGGR_ARRAY_GLOBAL_CMS:
            array_aggregator_shared_destroy(
                (array_aggregator_shared_t *)arr->cells[i]);
            break;
        }
    }

    aam_destroy_global_cms_array(arr);
    free(arr->cell_locks);
    free(arr->cells);
    free(arr);
    *arr_ptr = NULL;
}
