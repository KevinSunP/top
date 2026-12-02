#ifndef TOP_FILTER_H
#define TOP_FILTER_H

#include <stddef.h>
#include <kv_pair/kv_pair.h>

enum top_filter_field { TOP_FILTER_KEY = 0, TOP_FILTER_VALUE = 1 };

typedef struct top_filter {
    enum top_filter_field field;
    int min;
    int max;
} top_filter_t;

/* Selected survivors precede the untouched suffix. No state is retained. */
typedef struct top_filter_result {
    size_t selected;
    size_t survivors;
    size_t untouched;
    size_t eliminated;
} top_filter_result_t;

static inline int top_filter_valid(const top_filter_t *filter)
{
    return filter != NULL &&
        (filter->field == TOP_FILTER_KEY || filter->field == TOP_FILTER_VALUE) &&
        filter->min <= filter->max;
}
int top_filter_accepts(const top_filter_t *filter, kv_pair_t pair);
top_filter_result_t top_filter_prefix(const top_filter_t *filter,
    kv_pair_t *pairs, size_t count, size_t selected);

#endif
