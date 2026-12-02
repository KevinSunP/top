#include <aggregator/kv_stream.h>
#include <math.h>
#include <stdlib.h>
#include <string.h>

static uint64_t random64(kv_stream_t *g) {
    uint64_t z = (g->state += UINT64_C(0x9e3779b97f4a7c15));
    z = (z ^ (z >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)) * UINT64_C(0x94d049bb133111eb);
    return z ^ (z >> 31);
}
static uint32_t index_uniform(kv_stream_t *g, unsigned n) {
    uint64_t r, limit = UINT64_MAX - UINT64_MAX % n;
    do
        r = random64(g);
    while (r >= limit);
    return (uint32_t)(r % n);
}
int kv_stream_init(kv_stream_t *g, unsigned keys, double zipf, uint64_t seed, unsigned lane) {
    if (!g || !keys || !isfinite(zipf) || zipf < 0)
        return -1;
    *g = (kv_stream_t){.keys = keys,
                       .state = seed ^ ((uint64_t)(lane + 1) * UINT64_C(0xd1342543de82ef95))};
    if (zipf == 0)
        return 0;
    size_t n = keys;
    g->probability = malloc(n * sizeof(double));
    g->alias = malloc(n * sizeof(uint32_t));
    uint32_t *small = malloc(n * sizeof(uint32_t)), *large = malloc(n * sizeof(uint32_t));
    if (!g->probability || !g->alias || !small || !large) {
        free(small);
        free(large);
        kv_stream_destroy(g);
        return -1;
    }
    double sum = 0;
    for (size_t i = 0; i < n; i++) {
        g->probability[i] = pow((double)i + 1, -zipf);
        sum += g->probability[i];
    }
    size_t ns = 0, nl = 0;
    for (size_t i = 0; i < n; i++) {
        g->probability[i] *= n / sum;
        if (g->probability[i] < 1)
            small[ns++] = (uint32_t)i;
        else
            large[nl++] = (uint32_t)i;
    }
    while (ns && nl) {
        uint32_t s = small[--ns], l = large[--nl];
        g->alias[s] = l;
        g->probability[l] -= 1 - g->probability[s];
        if (g->probability[l] < 1)
            small[ns++] = l;
        else
            large[nl++] = l;
    }
    while (ns) {
        unsigned i = small[--ns];
        g->probability[i] = 1;
        g->alias[i] = i;
    }
    while (nl) {
        unsigned i = large[--nl];
        g->probability[i] = 1;
        g->alias[i] = i;
    }
    free(small);
    free(large);
    return 0;
}
typedef struct {
    kv_pair_t pair;
    unsigned frequency;
} ordered_pair;
static int order_ascending(const void *a, const void *b) {
    const ordered_pair *x = a, *y = b;
    if (x->frequency != y->frequency)
        return x->frequency > y->frequency ? 1 : -1;
    return (x->pair.key > y->pair.key) - (x->pair.key < y->pair.key);
}
static int order_descending(const void *a, const void *b) {
    const ordered_pair *x = a, *y = b;
    if (x->frequency != y->frequency)
        return x->frequency < y->frequency ? 1 : -1;
    return (x->pair.key > y->pair.key) - (x->pair.key < y->pair.key);
}
int kv_stream_configure_order(kv_stream_t *g, bool cyclic, unsigned order_mode) {
    if (order_mode > 2)
        return -1;
    g->cyclic = cyclic;
    g->order_mode = order_mode;
    if (order_mode && !g->counts)
        g->counts = calloc(g->keys, sizeof(*g->counts));
    return order_mode && !g->counts ? -1 : 0;
}
void kv_stream_generate(kv_stream_t *g, kv_pair_t *data, size_t n, bool distinct) {
    for (size_t i = 0; i < n; i++) {
        unsigned key = g->cyclic && !g->probability ? (unsigned)(g->cursor++ % g->keys)
                                                    : index_uniform(g, g->keys);
        if (g->probability && (random64(g) >> 11) * 0x1.0p-53 >= g->probability[key])
            key = g->alias[key];
        data[i].key = (int)key;
        data[i].val = distinct ? 1 : (int)(random64(g) % 1000000);
    }
    if (g->order_mode && g->probability) {
        memset(g->counts, 0, g->keys * sizeof(*g->counts));
        for (size_t i = 0; i < n; i++)
            g->counts[data[i].key]++;
        if (g->ordered_capacity < n) {
            void *buffer = realloc(g->ordered, n * sizeof(ordered_pair));
            if (!buffer)
                abort();
            g->ordered = buffer;
            g->ordered_capacity = n;
        }
        ordered_pair *ordered = g->ordered;
        for (size_t i = 0; i < n; i++)
            ordered[i] = (ordered_pair){data[i], g->counts[data[i].key]};
        qsort(ordered, n, sizeof(*ordered),
              g->order_mode == 1 ? order_descending : order_ascending);
        for (size_t i = 0; i < n; i++)
            data[i] = ordered[i].pair;
    }
}
void kv_stream_destroy(kv_stream_t *g) {
    free(g->probability);
    free(g->alias);
    free(g->counts);
    free(g->ordered);
    memset(g, 0, sizeof(*g));
}
