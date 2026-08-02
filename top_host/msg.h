#ifndef MSG_H
#define MSG_H

#include <stdint.h>
#include <types.h>

/* DOCA CC message types */


/** Message type header field indices */
#define MSG_TYPE_INIT 1000
#define MSG_TYPE_WRITE 1001
#define MSG_TYPE_WAIT 1002
#define MSG_TYPE_FREE 1003
#define MSG_TYPE_WAIT_BATCH 1004
#define MSG_TYPE_MMAP_EXPORT 1005

/* Init */
/** The host will send MSG_INIT to the DPU indicating that the host program has
 * started and ready to move on to the next shuffle round.
 * Logically it does not have to provide the mapper and recuder number. But it
 * will affect aggregator budget. We currently focus on one shuffle round and 
 * hardcode these numbers in DPU configuration.
 */
struct msg_init_t {
    int type;
    int eid;
    int sid;
    int num_mapper;
    int num_reducer;
};

/* MMAP export */
/** Initialization handshake message carrying one exported DOCA mmap.
 * The host may send these in any order during startup; the DPU validates the
 * region kind and builds the corresponding remote DMA structures.
 */
#define MSG_MMAP_REGION_WRITE 1
#define MSG_MMAP_REGION_READ 2
#define MSG_MMAP_REGION_SPILL 3

struct msg_mmap_export_t {
    int type;
    int region;
    uint32_t payload_len;
    uint8_t payload[];
};

/* Write */
/** Issue write tasks to the DPU.
 * msg_write_t is followed by an array of write_task_t.
 * The DPU will parse the blocks as partitioned blocks and dispatch them to 
 * workers for mapper-side computation.
 */
struct msg_write_t {
    int type;
    int num_task;
};
struct write_task_t {
    void *addr;
    size_t size;
};

/* Wait */
/** Return wait tasks to the Host.
 * msg_wait_t is a unit to report to the host that a block is ready for host
 * reducer processing.
 * msg_wait_batch_t is followed by an array of msg_wait_t.
 */
struct msg_wait_batch_t {
    int type;
    int num_task;
};
struct msg_wait_t {
    int type;
    void *addr;  // Host addr
    size_t size;  // This size include block metadata
};


/* Free */
/** Notify the Host that the write block has arrived to the DPU and the 
 * write mmap memory can be freed.
 */
struct msg_free_t {
    int type;
    int addr_num;
};


/* IPC keys */
/** IPC keys for intra-Host communication */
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

/** A no-op notifyer, possibly for sync */
struct msg_ipc_notify_t {
    int type;
};

/** A status notifyer */
struct msg_ipc_stat_t {
    int type;
    int stat;
};

/** A MSG_IPC_INIT from the map-reduce framework to the shuffle agent.
 * It tells the agent where the shared memory on Host is, and the agent will map
 * those memory regions in its own address space.
 */
struct msg_ipc_init_t {
    int type;
    void *write_data_base;
    void *read_data_base;
    void *ipc_data_base;
};

/** A MSG_IPC_BATCH that tells the agent to forward those messages. */
struct msg_ipc_batch_t {
    int type;
    void *addr;
    size_t size;
    int num_msg;
};


/* Shared memory keys */
/** Shared memory is used between the map-reduce framework and the shuffle agent. */
#define SHM_KEY_WRITE 5241
#define SHM_KEY_READ 5242
#define SHM_KEY_IPC 5243

#endif  // MSG_H
