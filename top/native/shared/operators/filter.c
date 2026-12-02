#include <operators/filter.h>
#include <assert.h>
#include <string.h>

int top_filter_accepts(const top_filter_t *filter, kv_pair_t pair)
{
    int value = filter->field == TOP_FILTER_KEY ? pair.key : pair.val;
    return value >= filter->min && value <= filter->max;
}

top_filter_result_t top_filter_prefix(const top_filter_t *filter,
    kv_pair_t *pairs, size_t count, size_t selected)
{
    assert(top_filter_valid(filter));
    assert(selected <= count && (count == 0 || pairs != NULL));
    top_filter_result_t result = {selected, 0, count - selected, 0};
    for(size_t i = 0; i < selected; ++i)
        if(top_filter_accepts(filter, pairs[i]))
            pairs[result.survivors++] = pairs[i];
    result.eliminated = selected - result.survivors;
    if(result.untouched > 0 && result.eliminated > 0)
        memmove(pairs + result.survivors, pairs + selected,
            result.untouched * sizeof(*pairs));
    return result;
}
