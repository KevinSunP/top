#include <record_spool.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

struct spool_chunk {
    struct spool_chunk *next;
    size_t count, offset;
    kv_pair_t pairs[];
};

static bool reserve(spool_budget_t *budget, size_t bytes)
{
    size_t used = atomic_load(&budget->used);
    do {
        if(bytes > budget->limit || used > budget->limit - bytes) return false;
    } while(!atomic_compare_exchange_weak(&budget->used, &used, used + bytes));
    size_t peak = atomic_load(&budget->peak);
    while(peak < used + bytes &&
          !atomic_compare_exchange_weak(&budget->peak, &peak, used + bytes)) {}
    return true;
}

static int transfer(int fd, void *buffer, size_t bytes, uint64_t offset, bool writing)
{
    char *p = buffer;
    while(bytes) {
        ssize_t n = writing ? pwrite(fd, p, bytes, (off_t)offset)
                            : pread(fd, p, bytes, (off_t)offset);
        if(n < 0 && errno == EINTR) continue;
        if(n <= 0) return -1;
        p += n; bytes -= (size_t)n; offset += (size_t)n;
    }
    return 0;
}

int record_spool_init(record_spool_t *s, spool_budget_t *budget, const char *directory)
{
    memset(s, 0, sizeof(*s));
    s->fd = -1;
    s->budget = budget;
    s->directory = strdup(directory);
    if(!s->directory) return -1;
    if(pthread_mutex_init(&s->mutex, NULL)) { free(s->directory); return -1; }
    return 0;
}

int record_spool_append(record_spool_t *s, const kv_pair_t *pairs, size_t count)
{
    if(count > (SIZE_MAX - sizeof(spool_chunk_t)) / sizeof(*pairs)) return -1;
    size_t bytes = count * sizeof(*pairs), allocation = sizeof(spool_chunk_t) + bytes;
    int rc = -1;
    pthread_mutex_lock(&s->mutex);
    if(s->finished) goto done;
    if(!count) { rc = 0; goto done; }
    if(s->fd < 0 && reserve(s->budget, allocation)) {
        spool_chunk_t *chunk = malloc(allocation);
        if(!chunk) { atomic_fetch_sub(&s->budget->used, allocation); goto done; }
        chunk->next = NULL; chunk->count = count; chunk->offset = 0;
        memcpy(chunk->pairs, pairs, bytes);
        if(s->tail) s->tail->next = chunk; else s->head = chunk;
        s->tail = chunk;
    } else {
        if(s->fd < 0) {
            size_t length = strlen(s->directory) + 32;
            char *path = malloc(length);
            if(!path) goto done;
            snprintf(path, length, "%s/top-records-XXXXXX", s->directory);
            s->fd = mkstemp(path);
            if(s->fd >= 0 && unlink(path) < 0) {
                close(s->fd); s->fd = -1;
            }
            free(path);
            if(s->fd < 0) goto done;
        }
        if(transfer(s->fd, (void *)pairs, bytes, s->spill_bytes, true) < 0) goto done;
        s->spill_bytes += bytes;
    }
    s->written += count;
    rc = 0;
done:
    pthread_mutex_unlock(&s->mutex);
    return rc;
}

void record_spool_finish(record_spool_t *s)
{
    pthread_mutex_lock(&s->mutex);
    s->finished = true;
    pthread_mutex_unlock(&s->mutex);
}

int record_spool_read(record_spool_t *s, uint64_t offset, kv_pair_t *out, int capacity)
{
    int copied = 0;
    pthread_mutex_lock(&s->mutex);
    if(offset != s->consumed || capacity <= 0) { copied = -1; goto done; }
    while(s->head && copied < capacity) {
        spool_chunk_t *chunk = s->head;
        size_t n = chunk->count - chunk->offset;
        if(n > (size_t)(capacity - copied)) n = (size_t)(capacity - copied);
        memcpy(out + copied, chunk->pairs + chunk->offset, n * sizeof(*out));
        copied += (int)n; chunk->offset += n;
        if(chunk->offset == chunk->count) {
            s->head = chunk->next;
            if(!s->head) s->tail = NULL;
            atomic_fetch_sub(&s->budget->used, sizeof(*chunk) + chunk->count * sizeof(*out));
            free(chunk);
        }
    }
    if(copied < capacity && s->spill_read < s->spill_bytes) {
        uint64_t n = (s->spill_bytes - s->spill_read) / sizeof(*out);
        if(n > (uint64_t)(capacity - copied)) n = (uint64_t)(capacity - copied);
        size_t bytes = (size_t)n * sizeof(*out);
        if(transfer(s->fd, out + copied, bytes, s->spill_read, false) < 0) {
            copied = -1; goto done;
        }
        s->spill_read += bytes; copied += (int)n;
    }
    s->consumed += copied;
    if(!copied && !s->finished) copied = -2;
done:
    pthread_mutex_unlock(&s->mutex);
    return copied;
}

void record_spool_destroy(record_spool_t *s)
{
    while(s->head) {
        spool_chunk_t *chunk = s->head;
        s->head = chunk->next;
        atomic_fetch_sub(&s->budget->used, sizeof(*chunk) + chunk->count * sizeof(kv_pair_t));
        free(chunk);
    }
    if(s->fd >= 0) close(s->fd);
    free(s->directory);
    pthread_mutex_destroy(&s->mutex);
}
