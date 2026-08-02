#ifndef __UTILS_H__
#define __UTILS_H__

#include <stdlib.h>
#include <stdint.h>

int save_buffer_into_a_file(const char *file_path, uint32_t file_size, const char *buffer);

char *hex_dump(const void *data, size_t size);

#endif  // __UTILS_H__