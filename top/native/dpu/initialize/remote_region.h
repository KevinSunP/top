#ifndef TOP_REMOTE_REGION_H
#define TOP_REMOTE_REGION_H
#include <stddef.h>
#include <stdint.h>

/* Exported memory lengths are independent of DPU staging capacity. */
static inline int top_remote_region_valid(const void *base, size_t bytes, size_t block)
{
    return base != NULL && block != 0 && bytes >= block && bytes % block == 0 &&
        bytes <= UINTPTR_MAX - (uintptr_t)base;
}
#endif
