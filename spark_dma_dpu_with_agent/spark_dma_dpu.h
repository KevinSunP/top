#ifndef __SPARK_DMA_DPU_H__
#define __SPARK_DMA_DPU_H__

#include <semaphore.h>

#include <doca_mmap.h>
#include <doca_comm_channel.h>
#include <doca_dev.h>

#include <rte_ethdev.h>
#include <rte_ether.h>
#include <rte_ring.h>

#include "mempool.h"
#include "rnet.h"
#include "hashmap.h"

/* Sizes definition */
#define SIZE_KB (1024UL)
#define SIZE_MB (1024UL * SIZE_KB)
#define SIZE_GB (1024UL * SIZE_MB)

/* Local mmap buffer size */
#define LOCAL_WRITE_BUF_SIZE (4UL * SIZE_GB)
#define LOCAL_SEND_BUF_SIZE (512UL * SIZE_MB)
#define LOCAL_READ_BUF_SIZE (512UL * SIZE_MB)
#define LOCAL_WAIT_BUF_SIZE (512UL * SIZE_MB)

/* DOCA Mempool size */
#define MAX_DMA_TASK 1024
#define MAX_DMA_DATA MAX_DMA_TASK
#define MAX_WORK_TASK 1024
#define MAX_RDMA_SEND_TASK 1024
#define MAX_RDMA_READ_TASK 1024
#define MAX_READ_AGGR_TASK 1024
#define MAX_READ_AGGR_TASK_PER_CORE 128

/* Lcore count */
#define MAX_WORKER_LCORE 5

/* DPDK Ring queue size */
#define DMA_RING_SIZE MAX_DMA_TASK
#define WORK_RING_SIZE MAX_WORK_TASK
#define RDMA_SEND_RING_SIZE MAX_RDMA_SEND_TASK
#define RDMA_READ_RING_SIZE MAX_RDMA_READ_TASK
#define READ_ARRG_RING_SIZE MAX_READ_AGGR_TASK_PER_CORE
/* Max local read request waiting */
#define LOCAL_READ_REQ_WAIT_RING_SIZE 1024

/* Scheduler loop parameters */
#define LOOP_CNT_MSG 10
#define LOOP_CNT_DMA_SUBMIT 10
#define LOOP_CNT_DMA_FINISH 10
#define LOOP_CHECK_INTERVAL_US 100

/* Address translation table size */
#define MAX_WRITE_MMAP_ADDR_ELE 1024

/* Local read request window size */
#define LOCAL_READ_REQ_WND_SIZE 1024

#define NOW_FREE_FLUSH_SIZE 512

/* Spark internal */
static int sid;  // shuffle id
static int num_mapper;
static int num_reducer;
static size_t max_write_task_size;  // max size of (mid, rid) block, before combined

/* DOCA mmaps */
static struct doca_mmap *write_data_mmap;  // host write mmap
static struct doca_mmap *read_data_mmap;  // host read mmap
static struct doca_mmap *local_write_buf_mmap;  // DPU write mmap
static struct doca_mmap *local_send_buf_mmap;  // DPU send mmap
static struct doca_mmap *local_read_buf_mmap;  // DPU read mmap
static struct doca_mmap *local_wait_buf_mmap;  // DPU wait mmap

/* DOCA CC */
static struct doca_comm_channel_ep_t *ep;
static struct doca_comm_channel_addr_t *peer_addr;
static struct doca_dev *cc_dev;
static struct doca_dev_rep *cc_dev_rep;

/* Memory pools */
static void *local_write_buf;
static struct mempool_t *local_write_buf_mempool;
static void *local_send_buf;
static struct mempool_t *local_send_buf_mempool;
static void *local_read_buf;
static struct mempool_t *local_read_buf_mempool;
static void *local_wait_buf;
static struct mempool_t *local_wait_buf_mempool;
/* Host read mmap memory is managed by DPU */
static void *remote_read_data;
static size_t remote_read_data_size;
static struct mempool_t *remote_read_data_mempool;

/* DPDK rings */
static struct rte_ring *dma_ring;
static struct rte_ring *work_ring;
static struct rte_ring *rdma_send_ring;
static struct rte_ring *rdma_read_ring;
static struct rte_ring *local_read_req_wait_ring;
static struct rte_ring *read_aggr_ring[MAX_WORKER_LCORE];

/* RNET control block */
static struct rnet_cb *cb;

/* Read aggregate hashmap */
static struct hashmap *read_aggr_hashmap[LOCAL_READ_REQ_WND_SIZE];
struct read_aggr_hashmap_trace_t {
    int task_cnt;
    int finished_cnt;
} read_aggr_hashmap_trace[LOCAL_READ_REQ_WND_SIZE];

static int worker_cnt;

/* Key value pair */
struct kv_pair_t {
    int key;
    int val;
};

/* Work task for DPDK ring */
struct work_task_t {
    int mid;
    int rid;
    void *remote_addr;
    void *addr;
    int num_kv;
};

/* Read aggr task for DPDK ring */
struct read_aggr_task_t {
    int mid;
    int rid;
    int msg_id;
    void *addr;
    int num_kv;
};

/* DMA task data type */
enum dma_task_data_type {
    DMA_TASK_DATA_WRITE,
    DMA_TASK_DATA_WORK,
    DMA_TASK_DATA_READ_REQUEST,
    DMA_TASK_DATA_READ_RESPONSE,
    DMA_TASK_DATA_READ_RESPONSE_FIN
};

/* DMA task data
    When DMA task is finished, the scheduler must know
    what triggers DMA to determine next task.
    */
struct dma_task_data_t {
    enum dma_task_data_type type;
    int mid;
    int rid;
    int num_kv;
    void *addr;
    size_t len;
    void *remote_addr;
    size_t remote_len;

    int msg_id;
};

/* SEND message queued */
struct rdma_send_msg_t {
    uint32_t size;
    char data[RNET_MEMBUF_SIZE];
};

/* Current READ target */
struct rdma_now_reading_t {
    int mid;
    int rid;
    int msg_id;
    void *addr;
    size_t size;
    uint64_t raddr;  // used for FREE
} now_reading;

struct rdma_send_msg_t *now_free;

/* Write mmap addr translation table entry
    When write task is finished and stored to host,
    address is registered for later remote read request.
    NOTE: Scheduler adds entry, Rx check entry, contention.
    */
struct write_mmap_addr_t {
    bool valid;
    int mid;
    int rid;
    void *addr;  // remote addr on host
    size_t len;
};
static struct write_mmap_addr_t write_mmap_addr_table[MAX_WRITE_MMAP_ADDR_ELE];
sem_t write_mmap_addr_table_lock;

/* Local read request stat entry
    When DPU received read request, it should be resposible to 
    collect all data from peer, and then write back to host.
    When all task is finished, DPU should send a wait msg
    to host and free the entry.
    NOTE: 
    Scheduler adds an entry. 
    Network only checks finish num, and set FIN for DMA.
    Scheduler then access finished field.
    No contention.
    */
struct local_read_req_stat_t {
    /* Flags */
    bool finished;  // Entry is finished, push wnd forward

    int msg_id;  // local read request id, used for hash

    /* For tracking finish status */
    int num_task;
    int num_finished;
    /* TODO: bitmap */
};
static struct local_read_req_stat_t local_read_req_stat[LOCAL_READ_REQ_WND_SIZE];
static int local_read_req_wnd_start;

/* Rx read request waiting table entry
    When a remote read task cannot find related write mmap addr 
    i.e. the write task is not finished on this DPU,
    the remote read request should be stored in this table.
    This indicate that once received a remote read task, 
    peer is responsible to send the data on its side.
    NOTE: Rx adds entry, Scheduler checks entry, contention.
    */
struct rx_read_req_wait_t {
    int mid;
    int rid;

    int msg_id;
    struct rx_read_req_wait_t *next;
};
static struct rx_read_req_wait_t rx_read_req_wait_head;
sem_t rx_read_req_wait_lock;

#endif //  __SPARK_DMA_DPU_H__