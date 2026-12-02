#include <operators/skyline.h>
#include <limits.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
/* Create anonymous spill files without changing process signal dispositions. */
static FILE *spill_file(void)
{
    const char *directory = getenv("TMPDIR");
    if(!directory || !directory[0]) directory = "/tmp";
    size_t length = strlen(directory) + sizeof("/top-skyline-XXXXXX");
    char *path = malloc(length);
    if(!path) return NULL;
    snprintf(path, length, "%s/top-skyline-XXXXXX", directory);
    int fd = mkstemp(path);
    if(fd >= 0 && unlink(path)) { close(fd); fd = -1; }
    free(path);
    if(fd < 0) return NULL;
    FILE *file = fdopen(fd, "w+b");
    if(!file) close(fd);
    return file;
}
int top_point_compare(const void *a, const void *b)
{
    const kv_pair_t *x = a, *y = b;
    if(x->key != y->key) return (x->key > y->key) - (x->key < y->key);
    return (x->val > y->val) - (x->val < y->val);
}
/* Weak dominance also removes duplicates while retaining one representative. */
static int covers(kv_pair_t a, kv_pair_t b) { return a.key <= b.key && a.val <= b.val; }
int top_skyline_prune(kv_pair_t *pairs, size_t count, size_t budget, size_t *survivors)
{
    if(!budget || !count) { *survivors = count; return 0; }
    if(budget > count) budget = count;
    if(budget > SIZE_MAX / sizeof(kv_pair_t)) return -1;
    kv_pair_t *cache = malloc(budget * sizeof(*cache));
    if(!cache) return -1;
    size_t resident = 0, emitted = 0;
    for(size_t i = 0; i < count; ++i) {
        kv_pair_t point = pairs[i];
        int discard = 0;
        for(size_t j = 0; j < resident; ++j) if(covers(cache[j], point)) { discard = 1; break; }
        if(discard) continue;
        for(size_t j = 0; j < resident;)
            if(covers(point, cache[j])) cache[j] = cache[--resident]; else ++j;
        if(resident == budget) pairs[emitted++] = cache[--resident];
        cache[resident++] = point;
    }
    memcpy(pairs + emitted, cache, resident * sizeof(*cache));
    *survivors = emitted + resident;
    free(cache);
    return 0;
}
static FILE *merge(FILE *a, FILE *b)
{
    FILE *out = spill_file();
    if(!out) return NULL;
    rewind(a); rewind(b);
    kv_pair_t x, y;
    int has_x = fread(&x, sizeof(x), 1, a) == 1, has_y = fread(&y, sizeof(y), 1, b) == 1;
    while(has_x || has_y) {
        int left = !has_y || (has_x && top_point_compare(&x, &y) <= 0);
        if(fwrite(left ? &x : &y, sizeof(x), 1, out) != 1) { fclose(out); return NULL; }
        if(left) has_x = fread(&x, sizeof(x), 1, a) == 1;
        else has_y = fread(&y, sizeof(y), 1, b) == 1;
    }
    if(ferror(a) || ferror(b) || fflush(out)) { fclose(out); return NULL; }
    rewind(out);
    return out;
}
static int flush(top_skyline_sort_t *state)
{
    if(!state->count) return 0;
    qsort(state->buffer, state->count, sizeof(kv_pair_t), top_point_compare);
    FILE *run = spill_file();
    if(!run) return -1;
    if(fwrite(state->buffer, sizeof(kv_pair_t), state->count, run) != state->count || fflush(run)) { fclose(run); return -1; }
    state->count = 0;
    for(size_t level = 0; level < 64; ++level) {
        if(!state->runs[level]) { state->runs[level] = run; return 0; }
        FILE *joined = merge(state->runs[level], run);
        fclose(run);
        if(!joined) return -1;
        fclose(state->runs[level]); state->runs[level] = NULL; run = joined;
    }
    fclose(run);
    return -1;
}
int top_skyline_init(top_skyline_sort_t *state, size_t run_pairs)
{
    memset(state, 0, sizeof(*state));
    if(!run_pairs || run_pairs > SIZE_MAX / sizeof(kv_pair_t)) return -1;
    state->buffer = malloc(run_pairs * sizeof(kv_pair_t)); state->capacity = run_pairs;
    return state->buffer ? 0 : -1;
}
int top_skyline_insert(top_skyline_sort_t *state, const kv_pair_t *pairs, size_t count)
{
    while(count) {
        size_t n = state->capacity - state->count;
        if(n > count) n = count;
        memcpy(state->buffer + state->count, pairs, n * sizeof(*pairs));
        state->count += n; pairs += n; count -= n;
        if(state->count == state->capacity && flush(state)) return -1;
    }
    return 0;
}
int top_skyline_finish(top_skyline_sort_t *state, FILE **output, size_t *count)
{
    *output = NULL; *count = 0;
    if(flush(state)) return -1;
    FILE *sorted = NULL;
    for(size_t i = 0; i < 64; ++i) if(state->runs[i]) {
        if(!sorted) { sorted = state->runs[i]; state->runs[i] = NULL; }
        else {
            FILE *joined = merge(sorted, state->runs[i]); fclose(sorted);
            if(!joined) return -1;
            fclose(state->runs[i]); state->runs[i] = NULL; sorted = joined;
        }
    }
    FILE *out = spill_file();
    if(!out) { if(sorted) fclose(sorted); return -1; }
    int have_best = 0, best_y = 0;
    kv_pair_t point;
    if(sorted) {
        rewind(sorted);
        while(fread(&point, sizeof(point), 1, sorted) == 1)
            if(!have_best || point.val < best_y) {
                if(fwrite(&point, sizeof(point), 1, out) != 1) { fclose(sorted); fclose(out); return -1; }
                best_y = point.val; have_best = 1; ++*count;
            }
        int failed = ferror(sorted); fclose(sorted);
        if(failed) { fclose(out); return -1; }
    }
    if(fflush(out)) { fclose(out); return -1; }
    rewind(out); *output = out; return 0;
}
void top_skyline_destroy(top_skyline_sort_t *state)
{
    for(size_t i = 0; i < 64; ++i) if(state->runs[i]) fclose(state->runs[i]);
    free(state->buffer); memset(state, 0, sizeof(*state));
}
