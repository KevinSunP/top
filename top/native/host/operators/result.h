#ifndef TOP_RESULT_H
#define TOP_RESULT_H
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/types.h>
#include <kv_pair/kv_pair.h>
typedef struct top_reducer_result {
    kv_pair_t *pairs;
    size_t count;
    FILE *stream;
} top_reducer_result_t;
static inline int top_result_read(const top_reducer_result_t *result, size_t offset,
    kv_pair_t *out, size_t count)
{
    if(offset > result->count || count > result->count - offset) return -1;
    if(!count) return 0;
    if(result->stream) {
        if(offset > INT64_MAX / sizeof(kv_pair_t) ||
            fseeko(result->stream, (off_t)(offset * sizeof(kv_pair_t)), SEEK_SET)) return -1;
        return fread(out, sizeof(*out), count, result->stream) == count ? 0 : -1;
    }
    memcpy(out, result->pairs + offset, count * sizeof(*out));
    return 0;
}
#endif
