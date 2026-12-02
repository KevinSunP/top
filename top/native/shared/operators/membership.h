#ifndef TOP_MEMBERSHIP_H
#define TOP_MEMBERSHIP_H
#include <stddef.h>
#include <stdint.h>
typedef struct top_membership {
    int *keys;
    size_t count;
    unsigned char *bloom;
    size_t bloom_bytes;
    unsigned hashes;
    int ready;
    unsigned char digest[32];
} top_membership_t;
/* Sorted decimal int32 keys, one per line. Adjacent duplicates are canonicalized.
 * Digest: SHA-256 of distinct sorted keys, each encoded as four little-endian bytes. */
int top_membership_load(top_membership_t *, const char *path, const char *digest,
    size_t budget_bytes, size_t bloom_bytes, unsigned hashes);
int top_membership_contains(const top_membership_t *, int key);
void top_membership_destroy(top_membership_t *);
#endif
