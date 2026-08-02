#ifndef __DOCA_CORE_COMMON_H__
#define __DOCA_CORE_COMMON_H__

#include <doca_mmap.h>
#include <doca_dev.h>

doca_error_t core_mmap_create_by_addr(void *addr, size_t size, struct doca_dev *dev, 
                    uint32_t access_flags, struct doca_mmap **mmap);

doca_error_t core_mmap_create_by_size(void **buffer, size_t size, struct doca_dev *dev, 
                    uint32_t access_flags, struct doca_mmap **mmap);

#endif  // __DOCA_CORE_COMMON_H__