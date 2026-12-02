#ifndef TOP_DIGEST_H
#define TOP_DIGEST_H
#include <stddef.h>
#include <stdint.h>
typedef struct top_sha256 { uint32_t h[8]; uint64_t bytes; unsigned char block[64]; size_t used; } top_sha256_t;
void top_sha256_init(top_sha256_t *);
void top_sha256_update(top_sha256_t *, const void *, size_t);
void top_sha256_finish(top_sha256_t *, unsigned char digest[32]);
void top_digest_hex(const unsigned char digest[32], char hex[65]);
#endif
