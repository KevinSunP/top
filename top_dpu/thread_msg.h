#ifndef THREAD_MSG
#define THREAD_MSG

#include "block_metadata.h"

#include <stddef.h>

struct doca_mmap;

enum dma_task_direction_t {
    DMA_TASK_HOST_TO_DPU = 1,
    DMA_TASK_DPU_TO_HOST,
};

/* DMA task queued to dma_ring.
    Scheduler is the only thread that should submit these tasks to DOCA DMA.
    */
struct dma_task_t {
    enum dma_task_direction_t direction;
    const void *src_addr;
    void *dst_addr;
    size_t size;
    struct doca_mmap *src_mmap;
    struct doca_mmap *dst_mmap;

    /**
     * data field points to dma_task_data_t and is passed back as DMA completion user_data.
     * This field is returned in the DMA completion event, and is used for updating states
     * or deciding what to do next with a block.
     */
    void *data;
};

/* DMA task data
    When DMA task is finished, the scheduler must know
    what triggers DMA to determine the next task.
    */
struct dma_task_data_t {
    void *addr;  // Local address on the DPU
    void *remote_addr;  // Remote address on the host

    /**
     * Buffer address in the RDMA send buffer.
     * Before retrieving a spill-back block from the host, we reserve a space in RDMA send buffer,
     * so that when the DMA from the host is finished, we can send the block immediately. 
     */
    void *send_addr;  
    struct block_metadata_t meta;
};

#endif  // THREAD_MSG
