#ifndef TOP_CONFIG_H
#define TOP_CONFIG_H

#include <configure/top_config_schema.h>


#define HOST_WRITE_MMAP_SIZE (2UL * SIZE_GB)
#define HOST_READ_MMAP_SIZE (4UL * SIZE_GB)
#define HOST_SPILL_MMAP_SIZE (2UL * SIZE_GB)

#define TOP_MAX_WORKER 64
#define TOP_MAX_BATCH_WRITE_TASK 128

#endif  // TOP_CONFIG_H
