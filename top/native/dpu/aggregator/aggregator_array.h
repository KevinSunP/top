#ifndef AGGREGATOR_ARRAY_H
#define AGGREGATOR_ARRAY_H

#include <stddef.h>
#include <kv_pair/kv_pair.h>

#ifdef __cplusplus
extern "C" {
#endif

/* =========================================================================
 * aggregator_array — a 1-D or 2-D array of aggregators for map-reduce.
 *
 * Shape:
 *   1-D (reducer-only):   nrows = 1, ncols = num_reducers
 *   2-D (mapper×reducer): nrows = num_mappers, ncols = num_reducers
 *
 * All cells in one array share the same aggregator type and sizing
 * parameters.  For AGGR_ARRAY_GLOBAL_CMS the array can either share one
 * atomic CMS across every cell or split that shared budget into one CMS per
 * reducer column (rid); all other types are fully independent.
 * ========================================================================= */

/* --------------------------------------------------------------------- */
/* Aggregator type                                                        */
/* --------------------------------------------------------------------- */

typedef enum {
    AGGR_HASHMAP_UNLIMITED = 0, /* A: unlimited hashmap (ideal aggregation)   */
    AGGR_HASHMAP_STABLE,        /* B: fixed hashmap, reject new keys when full */
    AGGR_HASHMAP_FLUSH,         /* C: fixed hashmap, dump-and-swap when full   */
    AGGR_ARRAY_FIFO,            /* D: array aggregator, FIFO eviction          */
    AGGR_ARRAY_CMS,             /* E: array aggregator, private CMS eviction   */
    AGGR_ARRAY_GLOBAL_CMS       /* F: array aggregator, shared atomic CMS      */
} aggregator_type_t;

typedef enum {
    AGGR_OP_REDUCE = 0,   /* ReduceByKey: aggregate by key with reduce_fn     */
    AGGR_OP_DISTINCT      /* Distinct: deduplicate exact (key, val) pairs     */
} aggregator_op_t;

/* --------------------------------------------------------------------- */
/* Configuration                                                          */
/*                                                                        */
/* Parameter names mirror the macro options used in the benchmark tests   */
/* (benchmark.c / benchmark_mt.c).  Fields irrelevant to the chosen type  */
/* are ignored.                                                           */
/* --------------------------------------------------------------------- */

typedef struct {
    aggregator_type_t type;
    aggregator_op_t op_mode;

    /* ---- Shape -------------------------------------------------------- */
    int nrows;   /* rows (mappers); set to 1 for a reducer-only 1-D array  */
    int ncols;   /* columns (reducers)                                      */

    /* ---- Hashmap parameters — types A / B / C ------------------------- */
    int hm_num_buckets;        /* HASHMAP_BUCKETS                          */
    int hm_max_entries;        /* HASHMAP_MAX_ENTRIES; 0 = unlimited (A)   */
    double hm_bucket_ratio;    /* auto-size only: buckets ~= ratio*entries */

    /* ---- Array-aggregator parameters — types D / E / F ---------------- */
    int arr_table_size;        /* D_TABLE_SIZE / E_TABLE_SIZE              */

    /* ---- Private CMS — type E only ------------------------------------ */
    int cms_depth;             /* CMS_DEPTH                                */
    int cms_width;             /* CMS_WIDTH                                */
    int cms_aging_interval;    /* CMS_AGING_INTERVAL                       */
    int cms_estimate_interval; /* CMS_EST_INTERVAL                         */

    /* ---- Global atomic CMS — type F only ------------------------------ */
    int gcms_depth;             /* F_CMS_DEPTH                             */
    int gcms_width;             /* F_CMS_WIDTH                             */
    int gcms_aging_interval;    /* F_CMS_AGING_INTERVAL                    */
    int gcms_estimate_interval; /* F_EST_INTERVAL                          */
    int gcms_split_by_rid;      /* 0 = one shared CMS, 1 = one CMS per rid */

    /* ---- Auto-size mode ----------------------------------------------- */
    /*
     * When use_auto_size != 0, the explicit capacity fields above
     * (hm_num_buckets, hm_max_entries, arr_table_size, cms_width) are
     * ignored and recomputed from max_aggregator_size:
     *
     *   A / B / C  target bucket ratio hm_bucket_ratio (default 2.0):
     *       max_entries = prev_prime((budget − hm_overhead) /
     *                                (entry_size + hm_bucket_ratio*ptr_size))
     *       num_buckets = prev_prime(hm_bucket_ratio × max_entries)
     *   D / F      array only:
     *       table_size  = prev_prime((budget − arr_overhead) / slot_size)
     *   E          array + private CMS (cms_depth fixed to 2):
     *       cms_width   = floor(avail × auto_cms_ratio) / 2
     *       table_size  = prev_prime(avail × (1−auto_cms_ratio) / slot_size)
     *
     * For type F the shared CMS dimensions (gcms_*) are always user-specified;
     * only arr_table_size is auto-computed (using the same formula as D).
     * When gcms_split_by_rid != 0, gcms_width is treated as the total shared
     * width before equal division across ncols rid-dedicated CMS instances,
     * so gcms_width must be divisible by ncols.
     * hm_bucket_ratio is ignored unless use_auto_size != 0.
     */
    int    use_auto_size;        /* 0 = manual sizes, 1 = auto-size          */
    size_t max_aggregator_size;  /* per-cell memory budget in bytes          */
    double auto_cms_ratio;       /* CMS share of budget for type E (e.g. 0.2)*/

    /* ---- Reduction function (same for every cell) --------------------- */
    /*
     * Used only when op_mode == AGGR_OP_REDUCE.
     * Distinct mode compares full (key, val) pairs and ignores reduce_fn.
     */
    int (*reduce_fn)(int, int);
} aggregator_array_config_t;

/* --------------------------------------------------------------------- */
/* Opaque handle                                                          */
/* --------------------------------------------------------------------- */

typedef struct aggregator_array aggregator_array_t;

/* Counts of KV records, measured under the cell lock. Returns may include
 * evicted historical records; only eliminated records represent reduction. */
typedef struct aggregator_observation {
    int resident_delta;
    int eliminated;
} aggregator_observation_t;

int aggregator_array_insert_observed(aggregator_array_t *arr, int row, int col,
    kv_pair_t *base, int n, double ratio, aggregator_observation_t *observation);

/* --------------------------------------------------------------------- */
/* (1) Initialization                                                     */
/* --------------------------------------------------------------------- */

/*
 * Allocate and initialise an aggregator array according to cfg.
 * Returns a valid handle on success, NULL on allocation failure.
 */
aggregator_array_t *aggregator_array_init(const aggregator_array_config_t *cfg);

/* --------------------------------------------------------------------- */
/* (2) Data insertion                                                     */
/* --------------------------------------------------------------------- */

/*
 * Insert key-value pairs from the block at base[0..n-1] into the
 * aggregator at (row, col).
 *
 * Only the first floor(ratio * n) pairs are fed to the aggregator; the
 * remaining pairs are "ratio-rejected" and treated as if they were never
 * processed.  ratio must be in [0.0, 1.0].
 *
 * Some of the processed pairs may be further rejected by the aggregator
 * itself (new key or pair when the table is full for STABLE; flushed pairs
 * for FLUSH; evicted pairs for FIFO / CMS / GLOBAL_CMS).
 *
 * Output is packed as R followed by B in base[0..return_value-1]. R contains
 * aggregator returns (possibly historical evictions/flushes), followed by
 * B = n - floor(ratio * n) untouched input pairs in their original order.
 * Thus R has return_value - B pairs. Passive callers may submit only the
 * B suffix again; replaying R changes CMS history and selection accounting.
 * aggregator_array_insert_observed has exactly the same packing contract.
 *
 * @return  Total number of leftover pairs now stored at base[0..].
 *          The caller should forward these downstream (e.g. to a reducer).
 */
int aggregator_array_insert(aggregator_array_t *arr, int row, int col,
                             kv_pair_t *base, int n, double ratio);

/* --------------------------------------------------------------------- */
/* (3) Dump                                                               */
/* --------------------------------------------------------------------- */

/*
 * Dump up to size aggregated entries from the aggregator at (row, col)
 * into buf.  Dumped entries are removed from the aggregator.
 *
 * Callers should invoke this in a loop until it returns 0 to fully drain
 * the aggregator:
 *
 *     int got;
 *     while ((got = aggregator_array_dump(arr, r, c, buf, BUF_SIZE)) > 0)
 *         process(buf, got);
 *
 * @return  Number of entries written to buf; 0 when the aggregator is
 *          empty.
 */
int aggregator_array_dump(aggregator_array_t *arr, int row, int col,
                          kv_pair_t *buf, int size);

/*
 * Return 1 when the aggregator at (row, col) has no entries, 0 otherwise.
 * Invalid arrays or indexes are treated as empty.
 */
int aggregator_array_is_empty(aggregator_array_t *arr, int row, int col);

/* --------------------------------------------------------------------- */
/* (4) Deletion                                                           */
/* --------------------------------------------------------------------- */

/*
 * Destroy the entire array and free all resources, including the shared
 * atomic CMS instance(s) for AGGR_ARRAY_GLOBAL_CMS.  The handle is set to
 * NULL.
 * Safe to call even if the aggregators still contain unconsumed entries.
 */
void aggregator_array_destroy(aggregator_array_t **arr_ptr);

#ifdef __cplusplus
}
#endif

#endif  /* AGGREGATOR_ARRAY_H */
