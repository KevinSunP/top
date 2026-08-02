#ifndef __CC_MSG_H__
#define __CC_MSG_H__

#include <stdlib.h>
#include <stdint.h>

/* Size definition */

#define SIZE_KB (1024UL)
#define SIZE_MB (1024UL * SIZE_KB)
#define SIZE_GB (1024UL * SIZE_MB)

/* Memory region sizes */

#define HOST_WRITE_MMAP_SIZE (2UL * SIZE_GB)
#define HOST_READ_MMAP_SIZE (4UL * SIZE_GB)
#define HOST_IPC_DATA_SIZE (32UL * SIZE_MB)
#define HOST_SPILL_MMAP_SIZE (2UL * SIZE_GB)

/* Data block parameters */

#define MAX_BLOCK_SIZE  (1UL * SIZE_MB)

/* Spark parameters */
#define MAX_MAPPER_PER_WORKER   32
#define MAX_REDUCER_PER_WORKER  32

/* Data block structure */

#define BLOCK_META_FLAG_FIN (1U << 0)
#define BLOCK_META_FLAG_BYPASS (1U << 1)

enum block_state_t {
    BLOCK_PARTITIONED = 1,
    BLOCK_LOCAL_AGGREGATE_DUMP,
    BLOCK_TRANSFERRED,
    BLOCK_REMOTE_AGGREGATE_DUMP,
    BLOCK_SPILLED_BACK,
    BLOCK_SPILLED_RETRIEVE,
};

struct block_metadata_t {
    int sid;
    int mid;
    int rid;

    size_t size;
    int num_kv;

    enum block_state_t state;
    int bid;

    uint32_t flag;
};

/* KV pair structure */

struct kv_pair_t {
    int key;
    int val;
};

/* Max # of kv pair stored in block, reserve space for metadata */
#define MAX_KV_PER_BLOCK      ((MAX_BLOCK_SIZE - sizeof(struct block_metadata_t)) / sizeof(struct kv_pair_t))

/* DOCA CC message types */

#define MSG_TYPE_INIT 1000
#define MSG_TYPE_WRITE 1001
#define MSG_TYPE_WAIT 1002
#define MSG_TYPE_FREE 1003
#define MSG_TYPE_WAIT_BATCH 1004

/* Init */
struct msg_init_t {
    int type;
    int eid;
    int sid;
    int num_mapper;
    int num_reducer;
    size_t max_write_size;
};

/* Write */
struct msg_write_t {
    int type;
    int num_task;
};

struct write_task_t {
    void *addr;
    size_t size;
};

/* Wait */
struct msg_wait_t {
    int type;
    void *addr;
    size_t size;
};

struct msg_wait_batch_t {
    int type;
    int num_task;
};

/* Free */
struct msg_free_t {
    int type;
    int addr_num;
};

/* IPC keys */

#define IPC_KEY_AGENT 1388
#define IPC_KEY_SPARK 1389
#define IPC_KEY_FREE 1390

/* IPC max message size */

#define MSGMAX 8192U

/* IPC message types */

#define MSG_TYPE_IPC_NOTIFY 2000
#define MSG_TYPE_IPC_STAT 2001
#define MSG_TYPE_IPC_INIT 2002
#define MSG_TYPE_IPC_BATCH 2003

#define IPC_STAT_SUCCESS 0
#define IPC_STAT_ERROR 1

struct msg_ipc_notify_t {
    int type;
};

struct msg_ipc_stat_t {
    int type;
    int stat;
};

struct msg_ipc_init_t {
    int type;
    void *write_data_base;
    void *read_data_base;
    void *ipc_data_base;
};

struct msg_ipc_batch_t {
    int type;
    void *addr;
    size_t size;
    int num_msg;
};

/* Shared memory keys */
#define SHM_KEY_WRITE 5241
#define SHM_KEY_READ 5242
#define SHM_KEY_IPC 5243

#endif  // __CC_MSG_H__