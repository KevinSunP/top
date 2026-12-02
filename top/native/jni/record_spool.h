#ifndef TOP_RECORD_SPOOL_H
#define TOP_RECORD_SPOOL_H

#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <kv_pair/kv_pair.h>

typedef struct spool_budget {
    size_t limit;
    atomic_size_t used, peak;
} spool_budget_t;

typedef struct spool_chunk spool_chunk_t;
typedef struct record_spool {
    pthread_mutex_t mutex;
    spool_budget_t *budget;
    spool_chunk_t *head, *tail;
    char *directory;
    int fd;
    uint64_t written, consumed, spill_bytes, spill_read;
    bool finished;
} record_spool_t;

int record_spool_init(record_spool_t *spool, spool_budget_t *budget, const char *directory);
int record_spool_append(record_spool_t *spool, const kv_pair_t *pairs, size_t count);
void record_spool_finish(record_spool_t *spool);
/* Sequential reads return records, -2 while waiting for input, or -1 on error. */
int record_spool_read(record_spool_t *spool, uint64_t offset, kv_pair_t *out, int capacity);
void record_spool_destroy(record_spool_t *spool);

#endif
