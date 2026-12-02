#ifndef TOP_CONFIG_H
#define TOP_CONFIG_H

#include <configure/top_config_schema.h>
#include <msg.h>
#include <lib_wrappers/cc_common.h>


/* == Worker settings == */

#define MAX_MAPPER_PER_WORKER   32
#define MAX_REDUCER_PER_WORKER  32
#define MAX_WORKER_LCORE 8

/* == Memory sizes == */

#define HOST_WRITE_MMAP_SIZE (2UL * SIZE_GB)
#define HOST_READ_MMAP_SIZE (4UL * SIZE_GB)
#define HOST_IPC_DATA_SIZE (32UL * SIZE_MB)
#define HOST_SPILL_MMAP_SIZE (2UL * SIZE_GB)

#define LOCAL_WRITE_BUF_SIZE (1UL * SIZE_GB)
#define LOCAL_WAIT_BUF_SIZE (1UL * SIZE_GB)
#define LOCAL_SPILL_BUF_SIZE (1UL * SIZE_GB)

/* == Inter thread communications == */

/* DPDK Mempool size */
/** These sizes should increase if the block size is smaller */
#define MAX_DMA_TASK 4096
#define MAX_DMA_DATA MAX_DMA_TASK
#define MAX_WORK_TASK 4096
#define MAX_READ_AGGR_TASK_PER_CORE 4096

/* DPDK Ring queue size */
/** The ring need only hold everything that the mempool have */
#define DMA_RING_SIZE MAX_DMA_TASK
#define WORK_RING_SIZE MAX_WORK_TASK
#define READ_ARRG_RING_SIZE MAX_READ_AGGR_TASK_PER_CORE

/* == Scheduler loop parameters == */

/** The scheduler loops on checking events.
 * Bellow are upper bounds of batch processing of different events.
 */
#define LOOP_CNT_MSG 10
#define LOOP_CNT_DMA_SUBMIT 10
#define LOOP_CNT_DMA_FINISH 10
/** The scheduler will have a timer to check some events,
 * like force flush some pending buffers.
 */
#define LOOP_CHECK_INTERVAL_US 100000

/* == Batch flush settings == */
/** Batching on Comch messages on host.
 * This is because we find that flooding small Comch messsage to host is not sound,
 * and could cause the link to break (connection reset by peer).
 * Logically there is now need for batching, which introduces feedback delay.
 */

/* Host MSG_FREE config */
#define HOST_FREE_MAX_NUM ((CC_MAX_MSG_SIZE - sizeof(struct msg_free_t)) / sizeof(void *))
#define HOST_FREE_FLUSH_NUM 256

/* HOST MSG_WAIT_BATCH config */
#define HOST_WAIT_MAX_NUM ((CC_MAX_MSG_SIZE - sizeof(struct msg_wait_t)) / sizeof(void *))
#define HOST_WAIT_FLUSH_NUM 64

#endif  // TOP_CONFIG_H
