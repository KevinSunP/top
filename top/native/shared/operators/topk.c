#include <operators/topk.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
int top_topk_compare(const void *a, const void *b)
{
    const kv_pair_t *x = a, *y = b;
    if(x->val != y->val) return (x->val < y->val) - (x->val > y->val);
    return (x->key > y->key) - (x->key < y->key);
}
int top_topk_init(top_topk_t *state, size_t k)
{
    memset(state, 0, sizeof(*state));
    if(k > SIZE_MAX / sizeof(kv_pair_t)) return -1;
    state->k = k;
    state->heap = k ? malloc(k * sizeof(kv_pair_t)) : NULL;
    return k && !state->heap ? -1 : 0;
}
void top_topk_destroy(top_topk_t *state) { free(state->heap); memset(state, 0, sizeof(*state)); }
static void swap(kv_pair_t *a, kv_pair_t *b) { kv_pair_t tmp = *a; *a = *b; *b = tmp; }
int top_topk_offer(top_topk_t *state, kv_pair_t pair)
{
    if(!state->k) return 0;
    if(state->count < state->k) {
        size_t i = state->count++;
        state->heap[i] = pair;
        while(i && top_topk_compare(&state->heap[i], &state->heap[(i - 1) / 2]) > 0) {
            swap(&state->heap[i], &state->heap[(i - 1) / 2]); i = (i - 1) / 2;
        }
        return 1;
    }
    if(top_topk_compare(&pair, &state->heap[0]) >= 0) return 0;
    state->heap[0] = pair;
    size_t i = 0;
    while(i < state->count / 2) {
        size_t child = 2 * i + 1;
        if(child + 1 < state->count && top_topk_compare(&state->heap[child + 1], &state->heap[child]) > 0) ++child;
        if(top_topk_compare(&state->heap[i], &state->heap[child]) >= 0) break;
        swap(&state->heap[i], &state->heap[child]); i = child;
    }
    return 1;
}
void top_topk_insert(top_topk_t *state, kv_pair_t pair) { (void)top_topk_offer(state, pair); }
void top_topk_array_destroy(top_topk_t **states, size_t count)
{
    if(!*states) return;
    for(size_t i = 0; i < count; ++i) top_topk_destroy(*states + i);
    free(*states); *states = NULL;
}
size_t top_topk_finish(top_topk_t *state, kv_pair_t *output)
{
    size_t n = state->count;
    if(n) { memcpy(output, state->heap, n * sizeof(*output)); qsort(output, n, sizeof(*output), top_topk_compare); }
    state->count = 0;
    return n;
}
