#ifndef TOP_DPU_COMPAT_BSD_STRING_H
#define TOP_DPU_COMPAT_BSD_STRING_H

#include <stddef.h>

size_t strlcpy(char *dst, const char *src, size_t size);
size_t strlcat(char *dst, const char *src, size_t size);

#endif
