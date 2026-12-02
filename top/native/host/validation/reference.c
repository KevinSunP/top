#include <validation/reference.h>
#include <configure/top_config_parser.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

int top_reference_partition(const top_ctx_t *ctx, int key)
{
    if(ctx->config.partitioner == TOP_PARTITIONER_CONSTANT) return 0;
    uint32_t ukey = (uint32_t)key;
    if(ctx->config.partitioner == TOP_PARTITIONER_RANGE) {
        uint64_t width = ((uint64_t)INT_MAX + 1 + ctx->num_reducer - 1) / ctx->num_reducer;
        uint64_t rid = ukey / width;
        return rid < (uint64_t)ctx->num_reducer ? (int)rid : ctx->num_reducer - 1;
    }
    return (int)(ukey % (uint32_t)ctx->num_reducer);
}

const char *top_reference_reduce_name(const top_ctx_t *ctx)
{
    const char *names[] = {"min", "max", "keep", "replace"};
    for(size_t i = 0; i < sizeof(names) / sizeof(*names); ++i)
        if(ctx->config.host_reducer_aggr_config.reduce_fn == top_config_reduce_fn_from_name(names[i]))
            return names[i];
    return "sum";
}

static int compare_pair(const void *a, const void *b)
{
    const kv_pair_t *x = a, *y = b;
    if(x->key != y->key) return (x->key > y->key) - (x->key < y->key);
    return (x->val > y->val) - (x->val < y->val);
}

static FILE *open_payload(const top_ctx_t *ctx, const char *kind, int rid, const char *mode)
{
    char path[PATH_MAX];
    if(snprintf(path, sizeof(path), "%s/%s_%d.bin", ctx->config.output.dir, kind, rid) >= (int)sizeof(path)) return NULL;
    return fopen(path, mode);
}

/* Fixed little-endian int32 pairs, independent of C struct padding. */
static int write_pair(FILE *fp, kv_pair_t pair)
{
    unsigned char bytes[8];
    uint32_t key = (uint32_t)pair.key, val = (uint32_t)pair.val;
    for(int i = 0; i < 4; ++i) {
        bytes[i] = (unsigned char)(key >> (8 * i));
        bytes[4 + i] = (unsigned char)(val >> (8 * i));
    }
    return fwrite(bytes, 1, sizeof(bytes), fp) == sizeof(bytes) ? 0 : -1;
}

static int read_pair(FILE *fp, kv_pair_t *pair)
{
    unsigned char bytes[8];
    size_t count = fread(bytes, 1, sizeof(bytes), fp);
    if(count == 0 && feof(fp)) return 0;
    if(count != sizeof(bytes)) return -1;
    uint32_t key = 0, val = 0;
    for(int i = 0; i < 4; ++i) {
        key |= (uint32_t)bytes[i] << (8 * i);
        val |= (uint32_t)bytes[4 + i] << (8 * i);
    }
    pair->key = (int32_t)key;
    pair->val = (int32_t)val;
    return 1;
}

int top_reference_prepare(top_ctx_t *ctx, kv_pair_t *global, size_t count)
{
    if(ctx->config.validation_mode == TOP_VALIDATION_NONE) return 0;
    if(ctx->config.validation_mode == TOP_VALIDATION_MASTER) {
        FILE *fp = open_payload(ctx, "input", 0, "wb");
        if(fp == NULL) return -1;
        int rc = 0;
        for(size_t i = 0; i < ctx->input_kv_count; ++i)
            if(write_pair(fp, ctx->input_data[i]) != 0) { rc = -1; break; }
        if(fclose(fp) != 0) rc = -1;
        if(ctx->config.mode == TOP_MODE_SEMIJOIN) {
            fp = open_payload(ctx, "build", 0, "wb"); if(!fp) return -1;
            for(size_t i = 0; i < ctx->build.count; ++i)
                if(write_pair(fp, (kv_pair_t){ctx->build.keys[i], 0})) rc = -1;
            if(fclose(fp)) rc = -1;
        }
        return rc;
    }
    FILE **files = calloc((size_t)ctx->num_reducer, sizeof(*files));
    if(files == NULL) return -1;
    int rc = -1;
    for(size_t i = 0; i < ctx->num_local_reducer; ++i) {
        int rid = ctx->local_reducer_ids[i];
        files[rid] = open_payload(ctx, "reference", rid, "wb");
        if(files[rid] == NULL) goto out;
    }
    /* Mapper shards retain their original order while the reference sorts a copy. */
    if(count > 1) qsort(global, count, sizeof(*global), ctx->config.mode == TOP_MODE_TOPK ? top_topk_compare : compare_pair);
    if(top_query_mode(ctx->config.mode)) {
        size_t *counts = calloc(ctx->num_reducer, sizeof(*counts));
        if(!counts) goto out;
        int best_y = 0, have_best = 0;
        for(size_t i = 0; i < count; ++i) {
            kv_pair_t pair = global[i]; int rid = top_reference_partition(ctx, pair.key);
            if(ctx->config.mode == TOP_MODE_TOPK && counts[rid] >= ctx->config.query.k) continue;
            if(ctx->config.mode == TOP_MODE_SKYLINE) {
                if(have_best && pair.val >= best_y) continue;
                best_y = pair.val; have_best = 1;
            }
            if(ctx->config.mode == TOP_MODE_SEMIJOIN && !top_membership_contains(&ctx->build, pair.key)) continue;
            ++counts[rid];
            if(files[rid] && write_pair(files[rid], pair)) { free(counts); goto out; }
        }
        free(counts); rc = 0; goto out;
    }
    const char *fn = top_reference_reduce_name(ctx);
    for(size_t i = 0; i < count;) {
        kv_pair_t expected = global[i++];
        if(ctx->config.mode == TOP_MODE_REDUCE) {
            int64_t sum = expected.val;
            while(i < count && global[i].key == expected.key) {
                int value = global[i++].val;
                if(strcmp(fn, "sum") == 0) sum += value;
                else if(strcmp(fn, "min") == 0 && value < expected.val) expected.val = value;
                else if(strcmp(fn, "max") == 0 && value > expected.val) expected.val = value;
                else if(strcmp(fn, "replace") == 0) expected.val = value;
            }
            if(strcmp(fn, "sum") == 0) {
                if(sum < INT_MIN || sum > INT_MAX) goto out;
                expected.val = (int)sum;
            }
        } else if(ctx->config.mode == TOP_MODE_DISTINCT) {
            while(i < count && compare_pair(&expected, &global[i]) == 0) ++i;
        }
        if(ctx->config.mode == TOP_MODE_FILTER) {
            int value = ctx->config.filter.field == TOP_FILTER_KEY ? expected.key : expected.val;
            if(value < ctx->config.filter.min || value > ctx->config.filter.max) continue;
        }
        int rid = top_reference_partition(ctx, expected.key);
        if(files[rid] != NULL && write_pair(files[rid], expected) != 0) goto out;
    }
    rc = 0;
out:
    for(int rid = 0; rid < ctx->num_reducer; ++rid)
        if(files[rid] != NULL && fclose(files[rid]) != 0) rc = -1;
    free(files);
    return rc;
}

int top_reference_validate(top_ctx_t *ctx, top_validation_summary_t *summary)
{
    memset(summary, 0, sizeof(*summary));
    summary->valid = true;
    if(ctx->config.validation_mode != TOP_VALIDATION_HOST) {
        summary->status = ctx->config.validation_mode == TOP_VALIDATION_NONE ? "not_verified" : "pending_master";
        return 0;
    }
    summary->status = "fail";
    for(size_t i = 0; i < ctx->num_local_reducer; ++i) {
        int rid = ctx->local_reducer_ids[i];
        top_reducer_result_t *result = &ctx->results[i];
        if(ctx->config.mode == TOP_MODE_SORT)
            for(size_t j = 1; j < result->count; ++j)
                if(result->pairs[j - 1].key > result->pairs[j].key) goto failed;
        for(size_t j = 0; j < result->count; ++j) {
            kv_pair_t pair;
            if(top_result_read(result, j, &pair, 1) || top_reference_partition(ctx, pair.key) != rid) goto failed;
        }
        if(result->count > 1 && ctx->config.mode != TOP_MODE_TOPK && !result->stream)
            qsort(result->pairs, result->count, sizeof(*result->pairs), compare_pair);
        FILE *fp = open_payload(ctx, "reference", rid, "rb");
        if(fp == NULL) goto failed;
        int matches = 1;
        kv_pair_t expected;
        for(size_t j = 0; j < result->count; ++j) {
            kv_pair_t actual;
            if(top_result_read(result, j, &actual, 1) || read_pair(fp, &expected) != 1 || compare_pair(&expected, &actual) != 0) {
                matches = 0;
                break;
            }
        }
        if(read_pair(fp, &expected) != 0) matches = 0;
        if(fclose(fp) != 0) matches = 0;
        if(!matches) goto failed;
        char path[PATH_MAX];
        snprintf(path, sizeof(path), "%s/reference_%d.bin", ctx->config.output.dir, rid);
        unlink(path);
        ++summary->checked_reducers;
        summary->checked_pairs += result->count;
    }
    summary->status = "pass";
    snprintf(summary->detail, sizeof(summary->detail), "exact comparison against full-input reference, including partition routing");
    return 0;
failed:
    summary->valid = false;
    snprintf(summary->detail, sizeof(summary->detail), "result differs from reference, is misrouted, unordered, or reference is unreadable");
    return -1;
}

int top_reference_export(top_ctx_t *ctx)
{
    if(ctx->config.validation_mode != TOP_VALIDATION_MASTER && ctx->config.mode != TOP_MODE_TOPK) return 0;
    for(size_t i = 0; i < ctx->num_local_reducer; ++i) {
        FILE *fp = open_payload(ctx, "result", ctx->local_reducer_ids[i], "wb");
        if(fp == NULL) return -1;
        int rc = 0;
        for(size_t j = 0; j < ctx->results[i].count; ++j) {
            kv_pair_t pair;
            if(top_result_read(&ctx->results[i], j, &pair, 1) || write_pair(fp, pair)) { rc = -1; break; }
        }
        if(fclose(fp) != 0) rc = -1;
        if(rc != 0) return rc;
    }
    return 0;
}
