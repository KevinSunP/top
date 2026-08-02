#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <net/if.h>

#include <doca_buf.h>
#include <doca_buf_inventory.h>
#include <doca_log.h>
#include <doca_dma.h>
#include <doca_error.h>

#include <rte_common.h>
#include <rte_eal.h>
#include <rte_ring.h>
#include <rte_lcore.h>
#include <rte_mempool.h>
#include <rte_ethdev.h>

#include "spark_dma_dpu.h"
#include "cc_common.h"
#include "cc_msg.h"
#include "dma_common.h"
#include "doca_core_common.h"
#include "dpdk_common.h"
#include "utils.h"
#include "hashmap.h"

DOCA_LOG_REGISTER(SPARK_DMA_DPU);

sem_t dbg_print_lock;  // DELETETHIS

/* End loop in threads */
volatile bool force_quit = false;

/* DMA core state */
static struct dma_state state = {0};

/* DPDK memory pools */
struct rte_mempool *dma_task_pool = NULL;
struct rte_mempool *dma_task_data_pool = NULL;
struct rte_mempool *work_task_pool = NULL;
struct rte_mempool *rdma_send_pool = NULL;
struct rte_mempool *rdma_read_pool = NULL;
struct rte_mempool *read_aggr_pool = NULL;

/* DELETETHIS */
// static inline void dbg_print_kv(char* type, int mid, int rid, void *addr, int num_kv, size_t size, bool has_size)
// {
    // struct kv_pair_t *arr;
    // int i;

    // if(num_kv == 0) {
    //     if(has_size) {
    //         num_kv = (size - 8) / sizeof(struct kv_pair_t);
    //     }
    //     else {
    //         num_kv = size / sizeof(struct kv_pair_t);
    //     }
    // }

    // if(size == 0) {
    //     if(has_size) {
    //         size = num_kv * sizeof(struct kv_pair_t) + 8;
    //     }
    //     else {
    //         size = num_kv * sizeof(struct kv_pair_t);
    //     }
    // }

    // if(has_size) {
    //     arr = (struct kv_pair_t *)((char *)addr + sizeof(size_t));
    // }
    // else {
    //     arr = (struct kv_pair_t *)addr;
    // }

    // sem_wait(&dbg_print_lock);

    // printf("### %s Block (%d, %d)\n", type, mid, rid);
    // printf("### num_kv: %d size: %lu metadata: %d\n", num_kv, size, has_size);

    // // for(i = 0; i < num_kv; i++) {
    // //     printf("### (%d, %d)\n", arr[i].key, arr[i].val);
    // // }

    // sem_post(&dbg_print_lock);
// }


/* Initialize DPDK */
static int
dpdk_init()
{
    int i;
    char ring_name[100] = {0};

    /* Initialize dpdk mempools */
    dma_task_pool = rte_mempool_create("DMA_TASK_POOL", MAX_DMA_TASK, sizeof(struct dma_task_t), 
                        0, 0, NULL, NULL, NULL, NULL, rte_socket_id(), 0);
    if(dma_task_pool == NULL) {
        DOCA_LOG_ERR("Failed to create DMA task mempool");
        return -1;
    }

    dma_task_data_pool = rte_mempool_create("DMA_TASK_DATA_POOL", MAX_DMA_TASK, sizeof(struct dma_task_data_t), 
                        0, 0, NULL, NULL, NULL, NULL, rte_socket_id(), 0);
    if(dma_task_data_pool == NULL) {
        DOCA_LOG_ERR("Failed to create dma task data mempool");
        return -1;
    }

    work_task_pool = rte_mempool_create("WORK_TASK_POOL", MAX_WORK_TASK, sizeof(struct work_task_t), 
                        0, 0, NULL, NULL, NULL, NULL, rte_socket_id(), 0);
    if(work_task_pool == NULL) {
        DOCA_LOG_ERR("Failed to create work task mempool");
        return -1;
    }

    rdma_send_pool = rte_mempool_create("RDMA_SEND_POOL", MAX_RDMA_SEND_TASK, sizeof(struct rdma_send_msg_t),
                        0, 0, NULL, NULL, NULL, NULL, rte_socket_id(), 0);
    if(rdma_send_pool == NULL) {
        DOCA_LOG_ERR("Failed to create rdma send mempool");
        return -1;
    }

    rdma_read_pool = rte_mempool_create("RDMA_READ_POOL", MAX_RDMA_READ_TASK, sizeof(struct rnet_read_addr_t),
                        0, 0, NULL, NULL, NULL, NULL, rte_socket_id(), 0);
    if(rdma_read_pool == NULL) {
        DOCA_LOG_ERR("Failed to create rdma read mempool");
        return -1;
    }

    read_aggr_pool = rte_mempool_create("READ_AGGR_POOL", MAX_READ_AGGR_TASK, sizeof(struct read_aggr_task_t),
                        0, 0, NULL, NULL, NULL, NULL, rte_socket_id(), 0);
    if(read_aggr_pool == NULL) {
        DOCA_LOG_ERR("Failed to create read aggr mempool");
        return -1;
    }

    DOCA_LOG_INFO("DPDK mempools created");

    /* Initialize ring buffers */
    dma_ring = rte_ring_create("dma_ring", DMA_RING_SIZE, rte_socket_id(), RING_F_SC_DEQ);
    if(dma_ring == NULL) {
        DOCA_LOG_ERR("Failed to create DMA ring");
        return -1;
    }

    work_ring = rte_ring_create("work_ring", WORK_RING_SIZE, rte_socket_id(), RING_F_SP_ENQ);
    if(work_ring == NULL) {
        DOCA_LOG_ERR("Failed to create work ring");
        return -1;
    }

    rdma_send_ring = rte_ring_create("rdma_send_ring", RDMA_SEND_RING_SIZE, rte_socket_id(), RING_F_SC_DEQ);
    if(rdma_send_ring == NULL) {
        DOCA_LOG_ERR("Failed to create rdma send ring");
        return -1;
    }

    rdma_read_ring = rte_ring_create("rdma_read_ring", RDMA_READ_RING_SIZE, rte_socket_id(), RING_F_SP_ENQ | RING_F_SC_DEQ);
    if(rdma_read_ring == NULL) {
        DOCA_LOG_ERR("Failed to create rdma read ring");
        return -1;
    }

    local_read_req_wait_ring = rte_ring_create("local_read_req_wait_ring", LOCAL_READ_REQ_WAIT_RING_SIZE, rte_socket_id(), 0);
    if(local_read_req_wait_ring == NULL) {
        DOCA_LOG_ERR("Failed to create Local read request waiting ring");
        return -1;
    }

    for(i = 0; i < MAX_WORKER_LCORE; i++) {
        memset(ring_name, 0, sizeof(ring_name));
        sprintf(ring_name, "read_aggr_ring_%d", i);
        read_aggr_ring[i] = rte_ring_create(ring_name, READ_ARRG_RING_SIZE, rte_socket_id(), RING_F_SP_ENQ | RING_F_SC_DEQ);
        if(read_aggr_ring[i] == NULL) {
            DOCA_LOG_ERR("Failed to create read aggr ring %d", i);
            return -1;
        }
    }
    
    DOCA_LOG_INFO("DPDK rings created");

    return 0;
}

static int
local_init(void)
{
    /* Malloc memory */
    local_write_buf = malloc(LOCAL_WRITE_BUF_SIZE);
    if(local_write_buf == NULL) {
        DOCA_LOG_ERR("Create local write buf failed");
        return -1;
    }
    local_send_buf = malloc(LOCAL_SEND_BUF_SIZE);
    if(local_send_buf == NULL) {
        DOCA_LOG_ERR("Create local send buf failed");
        return -1;
    }
    local_read_buf = malloc(LOCAL_READ_BUF_SIZE);
    if(local_read_buf == NULL) {
        DOCA_LOG_ERR("Create local read buf failed");
        return -1;
    }
    local_wait_buf = malloc(LOCAL_WAIT_BUF_SIZE);
    if(local_wait_buf == NULL) {
        DOCA_LOG_ERR("Create local wait buf failed");
        return -1;
    } 

    DOCA_LOG_INFO("Local memory allocated");

    sem_init(&write_mmap_addr_table_lock, 0, 1);
    sem_init(&rx_read_req_wait_lock, 0, 1);
    sem_init(&dbg_print_lock, 0, 1);  // DELETETHIS

    DOCA_LOG_INFO("Semaphore locks initialized");

    return 0;
}

static doca_error_t
agent_init(void)
{
    doca_error_t result;
    char msg_buf[CC_MAX_MSG_SIZE];
    size_t msg_len;

    DOCA_LOG_INFO("Initializing structures from agent");

    DOCA_LOG_INFO("Waiting for mmap export from agent...");

    /* Create remote mmaps */
    msg_len = CC_MAX_MSG_SIZE;
    result = cc_recv_msg(ep, (void *)msg_buf, &msg_len, &peer_addr);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to receive write mmap desc: %s", doca_get_error_string(result));
        return result;
    }

    result = doca_mmap_create_from_export(NULL, (const void *)msg_buf, msg_len,
                        state.dev, &write_data_mmap);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to create write mmap from export: %s", doca_get_error_string(result));
        return result;
    }

    msg_len = CC_MAX_MSG_SIZE;
    result = cc_recv_msg(ep, (void *)msg_buf, &msg_len, &peer_addr);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to receive read mmap desc: %s", doca_get_error_string(result));
        return result;
    }

    result = doca_mmap_create_from_export(NULL, (const void *)msg_buf, msg_len,
                        state.dev, &read_data_mmap);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to create read mmap from export: %s", doca_get_error_string(result));
        return result;
    }

    DOCA_LOG_INFO("Remote DOCA mmaps created");

    /* Get read mmap size for memory management */
    result = doca_mmap_get_memrange(read_data_mmap, (void *)(&remote_read_data), &remote_read_data_size);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to get read mmap size: %s", doca_get_error_string(result));
        return result;
    }

    DOCA_LOG_INFO("Structures from agent initialized");

    return result;
}

static doca_error_t
spark_init(void)
{
    int ret;
    doca_error_t result;
    struct msg_init_t msg_init = {0};
    char msg_buf[CC_MAX_MSG_SIZE];
    size_t msg_len;
    int i;

    /* Receive host init msg */
    DOCA_LOG_INFO("Waiting for init msg from host...");

    msg_len = sizeof(struct msg_init_t);
    result = cc_recv_msg(ep, (void *)(&msg_init), &msg_len, &peer_addr);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to receive init msg: %s", doca_get_error_string(result));
        return result;
    }
    if(msg_len != sizeof(msg_init)) {
        DOCA_LOG_ERR("Init msg has invalid len: expect %ld, found %ld", sizeof(struct msg_init_t), msg_len);
        return DOCA_ERROR_UNEXPECTED; 
    }

    /* Register local info */
    sid = msg_init.sid;
    num_mapper = msg_init.num_mapper;
    num_reducer = msg_init.num_reducer;
    max_write_task_size = msg_init.max_write_size;
    DOCA_LOG_INFO("Init msg received: sid %d num_mapper %d num_reducer %d max_write_task_size %lu", sid, num_mapper, num_reducer, max_write_task_size);
    
    /* Initialize remote mempool */
    ret = mempool_remote_create_by_addr(&remote_read_data_mempool, remote_read_data, remote_read_data_size, 
        max_write_task_size);
    if(ret < 0) {
        DOCA_LOG_ERR("Failed to create remote mempool");
        return DOCA_ERROR_UNEXPECTED;
    }

    /* Initialize local mempool */
    ret = mempool_create_by_addr(&local_write_buf_mempool, local_write_buf, LOCAL_WRITE_BUF_SIZE, max_write_task_size);
    if(ret < 0) {
        DOCA_LOG_ERR("Failed to create local write buf mempool");
        return DOCA_ERROR_UNEXPECTED;
    }

    ret = mempool_create_by_addr(&local_send_buf_mempool, local_send_buf, LOCAL_SEND_BUF_SIZE, max_write_task_size);
    if(ret < 0) {
        DOCA_LOG_ERR("Failed to create local send buf mempool");
        return DOCA_ERROR_UNEXPECTED;
    }

    ret = mempool_create_by_addr(&local_read_buf_mempool, local_read_buf, LOCAL_READ_BUF_SIZE, max_write_task_size);
    if(ret < 0) {
        DOCA_LOG_ERR("Failed to create local read buf mempool");
        return DOCA_ERROR_UNEXPECTED;
    }

    ret = mempool_create_by_addr(&local_wait_buf_mempool, local_wait_buf, LOCAL_WAIT_BUF_SIZE, max_write_task_size);
    if(ret < 0) {
        DOCA_LOG_ERR("Failed to create local wait buf mempool");
        return DOCA_ERROR_UNEXPECTED;
    }

    DOCA_LOG_INFO("Memory pools initiated");

    /* Initialize hashmap for local wait reduce */
    for(i = 0; i < LOCAL_READ_REQ_WND_SIZE; i++) {
        hashmap_create(&(read_aggr_hashmap[i]));
    }

    DOCA_LOG_INFO("Reduce hashmaps initiated");

    return DOCA_SUCCESS;
}

/* Enqueue local read msg to rdma send ring */
static inline void
msg_read_to_enq_rdma_send_ring(struct msg_read_t *msg_read)
{
    int ret;
    struct local_read_req_stat_t *stat;
    struct rdma_send_msg_t *send_msg;
    struct rnet_request_t *request;
    struct rnet_read_task_t *send_read_tasks;
    struct read_task_t *read_tasks;
    int i;

    /* Fill stat to trace */
    stat = &(local_read_req_stat[msg_read->msg_id % LOCAL_READ_REQ_WND_SIZE]);
    stat->finished = false;
    stat->msg_id = msg_read->msg_id;
    stat->num_task = msg_read->num_task;
    stat->num_finished = 0;

    /* Generate request */
    if(unlikely((ret = rte_mempool_get(rdma_send_pool, (void *)&send_msg)) < 0)) {
        DOCA_LOG_WARN("RDMA send pool get failed");
    }

    request = (struct rnet_request_t *)(send_msg->data);
    request->msg_type = rte_cpu_to_be_32(RNET_MSG_REQUEST);
    request->msg_id = rte_cpu_to_be_32(msg_read->msg_id);
    request->task_num = rte_cpu_to_be_32(msg_read->num_task);

    send_read_tasks = (struct rnet_read_task_t *)(request + 1);
    read_tasks = (struct read_task_t *)(msg_read + 1);
    for(i = 0; i < msg_read->num_task; i++) {
        send_read_tasks[i].mid = rte_cpu_to_be_32(read_tasks[i].mid);
        send_read_tasks[i].rid = rte_cpu_to_be_32(read_tasks[i].rid);
    }

    send_msg->size = sizeof(struct rnet_request_t) + msg_read->num_task * sizeof(struct rnet_read_task_t);
    
    if(unlikely((ret = rte_ring_enqueue(rdma_send_ring, (void *)send_msg)) < 0)) {
        DOCA_LOG_WARN("RDMA send ring full");
    }
}

/* Enqueue remote read request to DMA ring */
static inline void
recv_read_req_to_enq_dma_task_ring(int mid, int rid, int msg_id, void *remote_addr, size_t len, void *local_addr)
{
    int ret;
    struct dma_task_t *dma_task;
    struct dma_task_data_t *data;

    if(unlikely((ret = rte_mempool_get(dma_task_pool, (void *)(&dma_task))) < 0)) {
        DOCA_LOG_WARN("DMA mempool get failed");
    }
    memset(dma_task, 0, sizeof(struct dma_task_t));
    dma_task->direction = HOST_TO_DPU;
    dma_task->src_mmap = write_data_mmap;
    dma_task->src_addr = remote_addr;
    dma_task->dst_mmap = local_send_buf_mmap;
    dma_task->dst_addr = local_addr;
    dma_task->size = len;
    if(unlikely((ret = rte_mempool_get(dma_task_data_pool, (void *)(&(dma_task->data)))) < 0)) {
        DOCA_LOG_WARN("DMA data mempool get failed");
    }
    data = (struct dma_task_data_t *)(dma_task->data);
    data->type = DMA_TASK_DATA_READ_REQUEST;
    data->mid = mid;
    data->rid = rid;
    data->addr = dma_task->dst_addr;
    data->len = len;
    data->remote_addr = remote_addr;
    data->remote_len = len;
    data->msg_id = msg_id;

    /* DMA task can only be submitted by 1 thread, i.e scheduler, thus enqueue */
    if(unlikely((ret = rte_ring_enqueue(dma_ring, (void *)dma_task)) < 0)) {
        DOCA_LOG_WARN("DMA ring enqueue failed");
    } 
}

static inline int
write_mmap_addr_table_insert(int mid, int rid, void *addr, size_t len)
{
    int i;

    sem_wait(&write_mmap_addr_table_lock);

    for(i = 0; i < MAX_WRITE_MMAP_ADDR_ELE; i++) {
        if(!write_mmap_addr_table[i].valid) {
            write_mmap_addr_table[i].valid = true;
            write_mmap_addr_table[i].mid = mid;
            write_mmap_addr_table[i].rid = rid;
            write_mmap_addr_table[i].addr = addr;
            write_mmap_addr_table[i].len = len;
            sem_post(&write_mmap_addr_table_lock);
            return 0;
        }
    }

    sem_post(&write_mmap_addr_table_lock);
    return -1;  // no free entry
}

static inline int
write_mmap_addr_table_find_and_invalidate(int mid, int rid, void **addr, size_t *len)
{
    int i;

    sem_wait(&write_mmap_addr_table_lock);

    for(i = 0; i < MAX_WRITE_MMAP_ADDR_ELE; i++) {
        if(write_mmap_addr_table[i].valid) {
            if(write_mmap_addr_table[i].mid == mid 
                && write_mmap_addr_table[i].rid == rid) {
                    *addr = write_mmap_addr_table[i].addr;
                    *len = write_mmap_addr_table[i].len;
                    write_mmap_addr_table[i].valid = false;
                    sem_post(&write_mmap_addr_table_lock);
                    return 0;
                }
        }
    }

    sem_post(&write_mmap_addr_table_lock);
    return -1;  // no matching entry
}

static inline void
rx_read_req_wait_table_insert(int mid, int rid, int msg_id)
{
    struct rx_read_req_wait_t *element = malloc(sizeof(struct rx_read_req_wait_t));
    element->mid = mid;
    element->rid = rid;
    element->msg_id = msg_id;

    sem_wait(&rx_read_req_wait_lock);
    element->next = rx_read_req_wait_head.next;
    rx_read_req_wait_head.next = element;
    sem_post(&rx_read_req_wait_lock);
}

static inline int
rx_read_req_wait_table_find_and_pop(int mid, int rid, int *msg_id)
{
    struct rx_read_req_wait_t *prev, *element;

    sem_wait(&rx_read_req_wait_lock);
    prev = &rx_read_req_wait_head;
    element = rx_read_req_wait_head.next;

    while(element != NULL) {
        if(element->mid == mid && element->rid == rid) {
            prev->next = element->next;
            sem_post(&rx_read_req_wait_lock);
            *msg_id = element->msg_id;
            free(element);
            return 0;
        }
        prev = prev->next;
        element = element->next;
    }

    sem_post(&rx_read_req_wait_lock);
    return -1;  // no entry found
}

static inline void
rx_read_req_wait_table_check(void)
{
    int ret;
    struct rx_read_req_wait_t *prev, *element;
    void *addr, *local_addr;
    size_t len;

    sem_wait(&rx_read_req_wait_lock);
    prev = &rx_read_req_wait_head;
    element = rx_read_req_wait_head.next;

    while(element != NULL) {
        local_addr = mempool_alloc(local_send_buf_mempool);
        if(local_addr && (write_mmap_addr_table_find_and_invalidate(element->mid, element->rid, &addr, &len) == 0)) {
            recv_read_req_to_enq_dma_task_ring(element->mid, element->rid, element->msg_id, addr, len, local_addr);
            prev->next = element->next;
            free(element);
            element = prev->next;
        }
        else {
            if(local_addr) {
                mempool_free(local_send_buf_mempool, local_addr);
            }
            prev = prev->next;
            element = element->next;
        }
    }

    sem_post(&rx_read_req_wait_lock);
}

static inline doca_error_t
host_msg_handler(void *msg, size_t msg_len)
{
    doca_error_t result;
    int ret;
    int *type;
    struct msg_write_t *msg_write;
    struct write_task_t *write_tasks;
    int i;
    struct dma_task_t *dma_task;
    struct dma_task_data_t *dma_task_data;
    struct msg_read_t *msg_read, *msg_read_buf;

    if(unlikely(msg_len < 2)) {
        /* too short */
        DOCA_LOG_WARN("Scheduler received invalid message: too short");
        return DOCA_ERROR_INVALID_VALUE;
    }

    type = (int *)msg;
    switch (*type)
    {
    case MSG_TYPE_WRITE:
        msg_write = (struct msg_write_t *)msg;
        DOCA_LOG_INFO("[SCHED][W] Host --> msg_write msg_id %d mid %d num_task %d", msg_write->msg_id, msg_write->mid, msg_write->num_task);

        /* Submit DMA tasks */
        write_tasks = (struct write_task_t *)(msg_write + 1);
        for(i = 0; i < msg_write->num_task; i++){
            /* Create DMA task */
            if(unlikely((ret = rte_mempool_get(dma_task_pool, (void *)(&dma_task))) < 0)) {
                DOCA_LOG_WARN("DMA mempool get failed");
            }
            memset(dma_task, 0, sizeof(struct dma_task_t));
            dma_task->direction = HOST_TO_DPU;
            dma_task->src_mmap = write_data_mmap;
            dma_task->src_addr = write_tasks[i].addr;
            dma_task->dst_mmap = local_write_buf_mmap;
            dma_task->size = sizeof(struct kv_pair_t) * write_tasks[i].num_kv + sizeof(size_t);  // include size metadata
            dma_task->dst_addr = mempool_alloc(local_write_buf_mempool);

            /* Fill DMA data for worker */
            if(unlikely((ret = rte_mempool_get(dma_task_data_pool, (void *)&(dma_task->data))) < 0)) {
                DOCA_LOG_WARN("DMA data mempool get failed");
            }
            dma_task_data = (struct dma_task_data_t *)(dma_task->data);
            memset(dma_task_data, 0, sizeof(struct dma_task_data_t));
            dma_task_data->type = DMA_TASK_DATA_WRITE;
            dma_task_data->mid = msg_write->mid;
            dma_task_data->rid = write_tasks[i].rid;
            dma_task_data->num_kv = write_tasks[i].num_kv;
            dma_task_data->remote_addr = write_tasks[i].addr;
            dma_task_data->remote_len = dma_task->size;
            dma_task_data->addr = dma_task->dst_addr;
            dma_task_data->len = dma_task->size;
            dma_submit_task(&state, dma_task);
        }
        break;
    
    case MSG_TYPE_READ:
        msg_read = (struct msg_read_t *)msg;
        DOCA_LOG_INFO("[SCHED][R][LOCAL] Host --> msg_read %d num_task %d", msg_read->msg_id, msg_read->num_task);

        /* Check if msg_id exceeds window */
        if(unlikely(msg_read->msg_id >= local_read_req_wnd_start + LOCAL_READ_REQ_WND_SIZE)) {
            /* Request exceeds window, thus queued */
            DOCA_LOG_INFO("[SCHED][R][LOCAL] msg_read %d wait", msg_read->msg_id);
            msg_read_buf = malloc(sizeof(struct msg_read_t));
            if(msg_read_buf == NULL) {
                DOCA_LOG_ERR("Msg read buf alloc failed");
                return DOCA_ERROR_UNEXPECTED;
            }
            rte_memcpy(msg_read_buf, msg_read, msg_len);
            if(unlikely((ret = rte_ring_enqueue(local_read_req_wait_ring, (void *)msg_read_buf)) != 0)) {
                DOCA_LOG_WARN("Local read req wait ring full!");
            }
            break;
        }

        /* Send read request to peer */
        msg_read_to_enq_rdma_send_ring(msg_read);
        break;
    
    default:
        DOCA_LOG_WARN("[SCHED] Received invalid CC message");
        return DOCA_ERROR_INVALID_VALUE;
        break;
    }

    return DOCA_SUCCESS;
}

static inline doca_error_t
dma_event_handler(struct doca_event *event)
{
    doca_error_t result;
    int ret;
    struct dma_task_t *dma_task;
    struct dma_task_data_t *data;
    struct work_task_t *work_task;
    struct rdma_send_msg_t *send_msg;
    struct rnet_response_t *response;
    struct rnet_read_addr_t *addrs;
    struct msg_wait_t msg_wait;
    void *local_read_req;
    int reduce_hashmap_index;

    /* Check event status */
    result = (doca_error_t)(event->result.u64);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("DMA job event returned unsuccessfully: %s", doca_get_error_string(result));
        return result;
	}

    /* Free DMA task structure */
    dma_task = (struct dma_task_t *)event->user_data.ptr;
    data = (struct dma_task_data_t *)dma_task->data;
    //dma_free_task(dma_task);  // dma_task belongs to dpdk mempool now, no malloc and free
    doca_buf_refcount_rm(dma_task->src_buf, NULL);
	doca_buf_refcount_rm(dma_task->dst_buf, NULL);
    free(dma_task->dma_job);  // dma_job is a DOCA object created from malloc
    rte_mempool_put(dma_task_pool, (void *)dma_task);

    /* Next step */
    switch (data->type)
    {
    case DMA_TASK_DATA_WRITE:
        DOCA_LOG_INFO("[SCHED][W] (%d, %d) at (H: %p, L: %p) num_kv %d fetched", data->mid, data->rid, data->remote_addr, data->addr, data->num_kv);
        /* Pass to worker */
        if(unlikely((ret = rte_mempool_get(work_task_pool, (void *)(&work_task))) < 0)) {
            DOCA_LOG_WARN("Work mempool get failed");
        }
        work_task->mid = data->mid;
        work_task->rid = data->rid;
        work_task->remote_addr = data->remote_addr;
        work_task->addr = data->addr;
        work_task->num_kv = data->num_kv;
        rte_mempool_put(dma_task_data_pool, (void *)data);
        if(unlikely((ret = rte_ring_enqueue(work_ring, (void *)work_task)) < 0)) {
            DOCA_LOG_WARN("Work ring enqueue failed");
        }
        break;

    case DMA_TASK_DATA_WORK:
        DOCA_LOG_INFO("[SCHED][W] (%d, %d) write back H: %p len %lu", data->mid, data->rid, data->remote_addr, data->remote_len);
        /* Free local write buf memory */
        mempool_free(local_write_buf_mempool, data->addr);
        /* Register address 
            The address MUST NOT start with size metadata, but the actual kv payload.
            */
        if(unlikely((ret = write_mmap_addr_table_insert(data->mid, data->rid, 
            data->remote_addr + sizeof(size_t), data->remote_len - sizeof(size_t))) != 0)) {
                DOCA_LOG_WARN("Write mmap addr table full!");
            }
        rte_mempool_put(dma_task_data_pool, (void *)data);
        break;

    case DMA_TASK_DATA_READ_REQUEST:
        DOCA_LOG_INFO("[SCHED][R][REMOTE] (%d, %d) fetched for peer RDMA read", data->mid, data->rid);
        /* Pass to tx thread */
        if(unlikely((ret = rte_mempool_get(rdma_send_pool, (void *)&send_msg)) < 0)) {
            DOCA_LOG_WARN("RDMA send pool get failed");
        }
        response = (struct rnet_response_t *)send_msg->data;
        response->msg_type = rte_cpu_to_be_32(RNET_MSG_RESPONSE);
        response->addr_num = rte_cpu_to_be_32(1);
        addrs = (struct rnet_read_addr_t *)(response + 1);
        addrs[0].mid = rte_cpu_to_be_32(data->mid);
        addrs[0].rid = rte_cpu_to_be_32(data->rid);
        addrs[0].msg_id = rte_cpu_to_be_32(data->msg_id);
        addrs[0].buf = rte_cpu_to_be_64((uint64_t)data->addr);
        addrs[0].rkey = rte_cpu_to_be_32(cb->rsend_mr->rkey);
        addrs[0].size = rte_cpu_to_be_32(data->len);
        send_msg->size = sizeof(struct rnet_response_t) + sizeof(struct rnet_read_addr_t);
        rte_mempool_put(dma_task_data_pool, (void *)data);
        if(unlikely((ret = rte_ring_enqueue(rdma_send_ring, (void *)send_msg)))) {
            DOCA_LOG_WARN("RDMA send ring full");
        }
        break;
    
    case DMA_TASK_DATA_READ_RESPONSE:
    case DMA_TASK_DATA_READ_RESPONSE_FIN:
        reduce_hashmap_index = data->msg_id % LOCAL_READ_REQ_WND_SIZE;
        DOCA_LOG_INFO("[SCHED][R][LOCAL] msg_id %d block %d saved at H: %p len %lu", 
            data->msg_id, read_aggr_hashmap_trace[reduce_hashmap_index].finished_cnt, data->remote_addr, data->remote_len);
        /* Send wait msg */
        msg_wait.type = MSG_TYPE_WAIT;
        msg_wait.msg_id = data->msg_id;
        msg_wait.addr = data->remote_addr;
        msg_wait.size = data->remote_len;
        result = cc_send_msg(ep, &msg_wait, sizeof(struct msg_wait_t), &peer_addr);
        if(unlikely(result != DOCA_SUCCESS)) {
            DOCA_LOG_ERR("msg wait send failed: msg_id %d", data->msg_id);
        }
        /* Free mempool memory */
        mempool_free(local_wait_buf_mempool, data->addr);

        /* Check if all DMA tasks finished. If so, send wait finished msg. */
        read_aggr_hashmap_trace[reduce_hashmap_index].finished_cnt++; 
        if(unlikely(read_aggr_hashmap_trace[reduce_hashmap_index].task_cnt > 0)) {
            // all DMA tasks issued, so we can check if they all finished 
            if(unlikely(read_aggr_hashmap_trace[reduce_hashmap_index].finished_cnt 
                            == read_aggr_hashmap_trace[reduce_hashmap_index].task_cnt)) {
                DOCA_LOG_INFO("[SCHED][R][LOCAL] read msg_id %d done", data->msg_id);
                /* Send wait finish msg */
                msg_wait.type = MSG_TYPE_WAIT;
                msg_wait.msg_id = data->msg_id;
                msg_wait.addr = -1;
                msg_wait.size = -1;
                result = cc_send_msg(ep, &msg_wait, sizeof(struct msg_wait_t), &peer_addr);
                if(unlikely(result != DOCA_SUCCESS)) {
                    DOCA_LOG_ERR("msg wait send failed: msg_id %d", data->msg_id);
                }

                /* Stat finished */
                local_read_req_stat[reduce_hashmap_index].finished = true;
                /* Check if local read req stat wnd can proceed */
                if(local_read_req_stat[local_read_req_wnd_start].finished) {
                    while(local_read_req_stat[local_read_req_wnd_start].finished) {
                        local_read_req_wnd_start++;
                        if((ret = rte_ring_dequeue(local_read_req_wait_ring, &local_read_req) == 0)) {
                            msg_read_to_enq_rdma_send_ring((struct msg_read_t *)local_read_req);
                        }
                    }
                }
            }
        }
        
        rte_mempool_put(dma_task_data_pool, (void *)data);
        break;
    
    default:
        DOCA_LOG_WARN("[SCHED] DMA event handler received invalid data");
        return DOCA_ERROR_INVALID_VALUE;
        break;
    }

    return DOCA_SUCCESS;
}

/* Scheduler thread main function */
static int
scheduler_thread(void *args_ptr)
{
    int ret = 0;
    doca_error_t result;
    void *msg;
    size_t msg_len;
    int i;
    struct timespec ts = {
		.tv_nsec = SLEEP_IN_NANOS,
	};
    struct doca_event event = {0};
    struct dma_task_t *task;
    uint64_t prev_tsc, cur_tsc;
    const uint64_t drain_tsc = (rte_get_tsc_hz() + US_PER_S - 1) / US_PER_S *
			LOOP_CHECK_INTERVAL_US;

    DOCA_LOG_INFO("Scheduler thread started on lcore %d (main lcore)", rte_lcore_id());

    msg = malloc(CC_MAX_MSG_SIZE);
    if(msg == NULL) {
        DOCA_LOG_ERR("Scheduler failed to alloc memory");
        return -1;
    }

    prev_tsc = rte_rdtsc();

    while(!force_quit) {
        /* Check for msg from host */
        for(i = 0; i < LOOP_CNT_MSG; i++) {
            msg_len = CC_MAX_MSG_SIZE;
            if ((result = doca_comm_channel_ep_recvfrom(ep, msg, &msg_len,
						       DOCA_CC_MSG_FLAG_NONE, &peer_addr)) == DOCA_ERROR_AGAIN) {
		        //nanosleep(&ts, &ts);
                continue;
	        }
            host_msg_handler(msg, msg_len);
        }

        /* Submit dma task from dma_ring */
        for(i = 0; i < LOOP_CNT_DMA_SUBMIT; i++) {
            if((ret = rte_ring_dequeue(dma_ring, (void *)(&task))) < 0) {
                //nanosleep(&ts, &ts); 
                continue;
            }
            dma_submit_task(&state, task);
        }

        /* Check dma finish event */
        for(i = 0; i < LOOP_CNT_DMA_FINISH; i++) {
            if ((result = doca_workq_progress_retrieve(state.workq, &event, DOCA_WORKQ_RETRIEVE_FLAGS_NONE)) ==
	            DOCA_ERROR_AGAIN) {
		        //nanosleep(&ts, &ts);
                continue;
	        }
            dma_event_handler(&event);
        }

        cur_tsc = rte_rdtsc();
        if(unlikely(cur_tsc - prev_tsc > drain_tsc)) {
            /* Check if any rx read req data is ready */
            rx_read_req_wait_table_check();
            prev_tsc = cur_tsc;
        }
    }

    return 0;
}

/* Compare funciton for kv_pair_t */
static int 
cmpfunc(const void *a, const void *b) {
    return ((struct kv_pair_t *)a)->key - ((struct kv_pair_t *)b)->key;
}

/* Sort and combine consecutive kv_pair_t with the same key */
static int
sortAndCombineByKey(struct kv_pair_t* kv_arr, int num_kv) {
    int size = 0;
    int i;

    /* Sort first */
    qsort(kv_arr, num_kv, sizeof(struct kv_pair_t), cmpfunc);

    for (i = 1; i < num_kv; i++) {
       if (kv_arr[size].key == kv_arr[i].key) {
           kv_arr[size].val = kv_arr[size].val + kv_arr[i].val;
       }
       else {
           size++;
           kv_arr[size].key = kv_arr[i].key;
           kv_arr[size].val = kv_arr[i].val;
       }
    }

    return size + 1;
}

static inline int
work_loop(struct hashmap *map)
{
    int ret;
    struct work_task_t *work_task;
    struct kv_pair_t *kv_arr;
    int size, i, j;
    size_t *saved_size;
    struct dma_task_t *dma_task;
    struct dma_task_data_t *dma_task_data;

    /* Dequeue work from ring */
    if((ret = rte_ring_dequeue(work_ring, (void *)(&work_task))) < 0) {
        return -1;
    }

    /* DELETETHIS */
    // dbg_print_kv("Worker Recv", work_task->mid, work_task->rid, work_task->addr, work_task->num_kv, 0, 1);

    /* Reduce */
    kv_arr = (struct kv_pair_t *)((char *)work_task->addr + sizeof(size_t));
    /* Naive Solution */
    // size = 0;
    // for(i = 0; i < work_task->num_kv; i++) {
    //     for(j = 0; j < size; j++) {
    //         if(kv_arr[j].key == kv_arr[i].key) {
    //             kv_arr[j].val += kv_arr[i].val;
    //             break;
    //         }
    //     }
    //     if(j == size) {
    //         kv_arr[size].key = kv_arr[i].key;
    //         kv_arr[size].val = kv_arr[i].val;
    //         size++;
    //     }
    // }
    // qsort(kv_arr, size, sizeof(struct kv_pair_t), cmpfunc);  // DELETE UNLESS sort keys necessary

    /* In-place sort and combine */
    // size = sortAndCombineByKey(kv_arr, work_task->num_kv);

    /* Hash aggregation using per-worker hashmap */
    for(i = 0; i < work_task->num_kv; i++) {
        hashmap_insert_and_aggregate(map, kv_arr[i].key, kv_arr[i].val);
    }
    // NOTE: Here we assume that hashmap can be dumped to one buffer
    size = hashmap_dump_to_buffer_and_delete(map, (void *)kv_arr, max_write_task_size);
    if(unlikely(size <= 0)) {
        DOCA_LOG_WARN("Hashmap %p dumped with size of 0!", map);
    }

    DOCA_LOG_INFO("[WORKER] Done calc (%d, %d)", work_task->mid, work_task->rid);

    /* Save size as metadata */
    saved_size = (size_t *)(work_task->addr);
    *saved_size = size * sizeof(struct kv_pair_t);  // required by host local reducer

    /* DELETETHIS */
    // dbg_print_kv("Worker Done", work_task->mid, work_task->rid, work_task->addr, size, 0, 1);

    /* Enqueue DMA task */
    if(unlikely((ret = rte_mempool_get(dma_task_pool, (void*)(&dma_task))) < 0)) {
        DOCA_LOG_WARN("DMA mempool get failed");
    }
    memset(dma_task, 0, sizeof(struct dma_task_t));
    dma_task->direction = DPU_TO_HOST;
    dma_task->src_mmap = local_write_buf_mmap;
    dma_task->src_addr = work_task->addr;
    dma_task->dst_mmap = write_data_mmap;
    dma_task->dst_addr = work_task->remote_addr;
    dma_task->size = sizeof(struct kv_pair_t) * size + sizeof(size_t);  // include size metadata
    if(unlikely((ret = rte_mempool_get(dma_task_data_pool, &(dma_task->data))) < 0)) {
        DOCA_LOG_WARN("DMA data mempool get failed");
    }
    dma_task_data = (struct dma_task_data_t *)(dma_task->data);
    memset(dma_task_data, 0, sizeof(struct dma_task_data_t));
    dma_task_data->type = DMA_TASK_DATA_WORK;
    dma_task_data->mid = work_task->mid;
    dma_task_data->rid = work_task->rid;
    dma_task_data->num_kv = work_task->num_kv;
    dma_task_data->addr = work_task->addr;
    dma_task_data->len = dma_task->size;
    dma_task_data->remote_addr = work_task->remote_addr;
    dma_task_data->remote_len = dma_task->size;
        
    /* DMA task can only be submitted by 1 thread, i.e scheduler, thus enqueue */
    if(unlikely((ret = rte_ring_enqueue(dma_ring, (void *)dma_task)) < 0)) {
        DOCA_LOG_WARN("DMA ring enqueue failed");
    }

    rte_mempool_put(work_task_pool, work_task);
    return 0;
}

static inline int
read_aggr_loop(int worker_id)
{
    int ret;
    struct read_aggr_task_t *read_aggr_task;
    struct kv_pair_t *kv_arr;
    int mid, rid, msg_id, num_kv, reduce_hashmap_index;
    void *addr;
    struct hashmap *map;
    int i;
    struct local_read_req_stat_t *stat;
    int task_cnt;
    void *wait_addr;
    size_t size;
    struct dma_task_t *dma_task;
    struct dma_task_data_t *dma_task_data;

    /* Dequeue work from ring */
    if((ret = rte_ring_dequeue(read_aggr_ring[worker_id], (void *)(&read_aggr_task))) < 0) {
        return -1;
    }

    kv_arr = (struct kv_pair_t *)(read_aggr_task->addr);  // no size_t metadata
    mid = read_aggr_task->mid;
    rid = read_aggr_task->rid;
    msg_id = read_aggr_task->msg_id;
    addr = read_aggr_task->addr;
    num_kv = read_aggr_task->num_kv;
    reduce_hashmap_index = read_aggr_task->msg_id % LOCAL_READ_REQ_WND_SIZE;
    rte_mempool_put(read_aggr_pool, (void *)read_aggr_task);

    /* Reduce */
    map = read_aggr_hashmap[reduce_hashmap_index];
    /* Hash aggregation using per-reducer hashmap */
    for(i = 0; i < num_kv; i++) {
        hashmap_insert_and_aggregate(map, kv_arr[i].key, kv_arr[i].val);
    }
    mempool_free(local_read_buf_mempool, addr);
        
    /* Update table */
    stat = &(local_read_req_stat[reduce_hashmap_index]);
    stat->num_finished++;
    DOCA_LOG_INFO("[REDC] msg_id %d recv block (%d, %d) inserted, stat (num_finished %d / num_task %d), hashmap inserted items %d", 
        msg_id, mid, rid, stat->num_finished, stat->num_task, map->inserted_items);

    /* Check if read msg has finisehd, issue DMA */
    if(unlikely(stat->num_finished == stat->num_task)) {
        read_aggr_hashmap_trace[reduce_hashmap_index].task_cnt = 0;
        read_aggr_hashmap_trace[reduce_hashmap_index].finished_cnt = 0;
        task_cnt = 0;
        while(map->inserted_items > 0) {
            wait_addr = mempool_alloc(local_wait_buf_mempool);
            size = hashmap_dump_to_buffer_and_delete(map, wait_addr, max_write_task_size) * 2 * sizeof(int);
            if(unlikely((ret = rte_mempool_get(dma_task_pool, (void*)(&dma_task))) < 0)) {
                DOCA_LOG_WARN("DMA mempool get failed");
            }
            memset(dma_task, 0, sizeof(struct dma_task_t));
            dma_task->direction = DPU_TO_HOST;
            dma_task->src_mmap = local_wait_buf_mmap;
            dma_task->src_addr = wait_addr;
            dma_task->dst_mmap = read_data_mmap;
            dma_task->dst_addr = mempool_remote_alloc(remote_read_data_mempool);
            dma_task->size = size;
            if(unlikely((ret = rte_mempool_get(dma_task_data_pool, &(dma_task->data))) < 0)) {
                DOCA_LOG_WARN("DMA data mempool get failed");
            }
            dma_task_data = (struct dma_task_data_t *)(dma_task->data);
            memset(dma_task_data, 0, sizeof(struct dma_task_data_t));
            if(unlikely(map->inserted_items == 0)) {
                dma_task_data->type = DMA_TASK_DATA_READ_RESPONSE_FIN;
            }
            else {
                dma_task_data->type = DMA_TASK_DATA_READ_RESPONSE;
            }
            dma_task_data->mid = mid;
            dma_task_data->rid = rid;
            dma_task_data->num_kv = size;
            dma_task_data->addr = wait_addr;
            dma_task_data->len = dma_task->size;
            dma_task_data->remote_addr = dma_task->dst_addr;
            dma_task_data->remote_len = dma_task->size;
            dma_task_data->msg_id = msg_id;

            task_cnt++;
            if(unlikely(map->inserted_items == 0)) {
                // Last DMA request, fill in task_cnt before issuing last DMA
                read_aggr_hashmap_trace[reduce_hashmap_index].task_cnt = task_cnt; 
                DOCA_LOG_INFO("[REDC] msg_id %d finished aggrregation", msg_id);
            }

            /* DMA task can only be submitted by 1 thread, i.e scheduler, thus enqueue */
            if(unlikely((ret = rte_ring_enqueue(dma_ring, (void *)dma_task)) < 0)) {
                DOCA_LOG_WARN("DMA ring enqueue failed");
            }
        }
    }
}

/* Worker thread main function */
static int
worker_thread(void *args_ptr)
{
    int ret;
    struct hashmap *map;
    int worker_id;
    
    worker_id = (int)args_ptr;

    DOCA_LOG_INFO("Worker thread started on lcore %d", rte_lcore_id());

    hashmap_create(&map);

    while(!force_quit) {
        ret = work_loop(map);
        if(unlikely(ret < 0)) {
            ret = read_aggr_loop(worker_id);
        }
    }

    hashmap_delete(map);
    map = NULL;

    return 0;
}

static inline void
rdma_recv_handler(void)
{
    int ret;
    int type;
    int i, msg_id, mid, rid, task_num;
    struct rnet_request_t *request;
    struct rnet_read_task_t *tasks;
    void *addr, *local_addr;
    size_t len;
    struct rnet_response_t *response;
    struct rnet_read_addr_t *addrs;
    struct rnet_read_addr_t *addr_ele;
    struct rnet_free_info_t *free_info;
    int free_num;
    uint64_t *free_addrs;

    /* DELETETHIS print all recv buffer status, if interpretable */
    // for(int i = 0; i < RNET_NUM_RECV_BUF; i++) {
    //     type = rte_be_to_cpu_32(*(int *)(cb->recv_buf[i]));
    //     switch (type)
    // {
    // case RNET_MSG_NOP:
    //     DOCA_LOG_WARN("RDMA RECV NOP");
    //     break;
    // case RNET_MSG_REQUEST:
    //     /* Find requested block, otherwise insert to wait table */
    //     request = (struct rnet_request_t *)(cb->recv_buf[i]);
    //     msg_id = rte_be_to_cpu_32(request->msg_id);
    //     task_num = rte_be_to_cpu_32(request->task_num);
    //     DOCA_LOG_INFO("[RDMA][RECV] REQUEST msg_id %d task_num %d", msg_id, task_num);
    //     break;
    // case RNET_MSG_RESPONSE:
    //     /* Save addr for later READ */
    //     response = (struct rnet_response_t *)(cb->recv_buf[i]);
    //     addrs = (struct rnet_read_addr_t *)(response + 1);
    //     DOCA_LOG_INFO("[RECV] RESPONSE mid %d rid %d msg_id %d", rte_be_to_cpu_32(addrs[0].mid), 
    //         rte_be_to_cpu_32(addrs[0].rid), rte_be_to_cpu_32(addrs[0].msg_id));
    //     break;
    // default:
    //     DOCA_LOG_WARN("RDMA RECV unknown message");
    //     break;
    // }
    // }

    type = rte_be_to_cpu_32(*(int *)(cb->recv_buf[cb->recv_no]));
    switch (type)
    {
    case RNET_MSG_NOP:
        DOCA_LOG_WARN("[RDMA][RECV] NOP");
        break;
    case RNET_MSG_REQUEST:
        /* Find requested block, otherwise insert to wait table */
        request = (struct rnet_request_t *)(cb->recv_buf[cb->recv_no]);
        msg_id = rte_be_to_cpu_32(request->msg_id);
        task_num = rte_be_to_cpu_32(request->task_num);
        DOCA_LOG_INFO("[RDMA][RECV] REQUEST msg_id %d task_num %d", msg_id, task_num);
        tasks = (struct rnet_read_task_t *)(request + 1);
        for(i = 0; i < task_num; i++) {
            mid = rte_be_to_cpu_32(tasks[i].mid);
            rid = rte_be_to_cpu_32(tasks[i].rid);
            local_addr = mempool_alloc(local_send_buf_mempool);
            if(local_addr && (write_mmap_addr_table_find_and_invalidate(mid, rid, &addr, &len) == 0)) {
                DOCA_LOG_INFO("[RDMA][RECV] Fetching: (%d, %d) in msg_id %d at H: %p len %lu", mid, rid, msg_id, addr, len);
                recv_read_req_to_enq_dma_task_ring(mid, rid, msg_id, addr, len, local_addr);
            }
            else {
                DOCA_LOG_INFO("[RDMA][RECV] Waiting: (%d, %d) in msg_id %d: %s", mid, rid, msg_id, 
                    local_addr ? "no entry" : "no mem");
                if(local_addr) {
                    mempool_free(local_send_buf_mempool, local_addr);
                }
                rx_read_req_wait_table_insert(mid, rid, msg_id);
            }
        }
        break;
    case RNET_MSG_RESPONSE:
        /* Save addr for later READ */
        response = (struct rnet_response_t *)(cb->recv_buf[cb->recv_no]);
        addrs = (struct rnet_read_addr_t *)(response + 1);
        if(unlikely((ret = rte_mempool_get(rdma_read_pool, (void *)&addr_ele)) < 0)) {
            DOCA_LOG_WARN("RDMA READ mempool get failed");
        }
        /* All data in NBO to match struct type rte_be_xx */
        addr_ele->mid = addrs[0].mid;
        addr_ele->rid = addrs[0].rid;
        addr_ele->msg_id = addrs[0].msg_id;
        addr_ele->buf = addrs[0].buf;
        addr_ele->rkey = addrs[0].rkey;
        addr_ele->size = addrs[0].size;
        DOCA_LOG_INFO("[RDMA][RECV] RESPONSE mid %d rid %d msg_id %d", rte_be_to_cpu_32(addr_ele->mid), 
            rte_be_to_cpu_32(addr_ele->rid), rte_be_to_cpu_32(addr_ele->msg_id));
        if(unlikely((ret = rte_ring_enqueue(rdma_read_ring, addr_ele)) < 0)) {
            DOCA_LOG_WARN("RDMA READ ring enqueue failed");
        }
        break;
    case RNET_MSG_FREE:
        free_info = (struct rnet_free_info_t *)(cb->recv_buf[cb->recv_no]);
        free_num = rte_be_to_cpu_32(free_info->addr_num);
        DOCA_LOG_INFO("[RDMA][RECV] FREE addr_num %d", free_num);
        free_addrs = (uint64_t *)(free_info + 1);
        for(i = 0; i < free_num; i++) {
            mempool_free(local_send_buf_mempool, (void *)rte_be_to_cpu_64(free_addrs[i]));
            DOCA_LOG_INFO("[RDMA][RECV] freed %lu", rte_be_to_cpu_64(free_addrs[i]));
        }
        break;
    default:
        DOCA_LOG_WARN("RDMA RECV unknown message");
        break;
    }
}

static inline void
rdma_read_handler(void)
{
    int ret;
    struct local_read_req_stat_t *stat;
    struct read_aggr_task_t *read_aggr_task;
    struct rnet_free_info_t *free_info;
    uint64_t *addrs;
    int ring_id;

    DOCA_LOG_INFO("[RDMA][READ] Finished READ mid %d rid %d msg_id %d", now_reading.mid, now_reading.rid, now_reading.msg_id);

    /* Enqueue read aggr ring */
    if(unlikely((ret = rte_mempool_get(read_aggr_pool, (void *)&read_aggr_task)) < 0)) {
        DOCA_LOG_WARN("read aggr pool get failed");
    }
    read_aggr_task->mid = now_reading.mid;
    read_aggr_task->rid = now_reading.rid;
    read_aggr_task->msg_id = now_reading.msg_id;
    read_aggr_task->addr = now_reading.addr;
    read_aggr_task->num_kv = now_reading.size / sizeof(struct kv_pair_t);
    ring_id = read_aggr_task->msg_id % worker_cnt;
    if(unlikely((ret = rte_ring_enqueue(read_aggr_ring[ring_id], read_aggr_task)) < 0)) {
        DOCA_LOG_WARN("read aggr ring %d full", ring_id);
    }

    /* Send FREE msg to peer */
    if(unlikely(now_free == NULL)) {
        if(unlikely((ret = rte_mempool_get(rdma_send_pool, (void *)&now_free)) < 0)) {
            DOCA_LOG_WARN("RDMA send pool get failed");
        }
        free_info = (struct rnet_free_info_t *)now_free->data;
        free_info->msg_type = rte_cpu_to_be_32(RNET_MSG_FREE);
        free_info->addr_num = 0;
        now_free->size = sizeof(struct rnet_free_info_t);
    }

    free_info = (struct rnet_free_info_t *)now_free->data;
    addrs = (uint64_t *)(free_info + 1);
    addrs[free_info->addr_num] = rte_cpu_to_be_64(now_reading.raddr);
    free_info->addr_num++;
    now_free->size += sizeof(uint64_t);

    if(unlikely(now_free->size >= NOW_FREE_FLUSH_SIZE)) {
        free_info->addr_num = rte_cpu_to_be_32(free_info->addr_num);
        if(unlikely((ret = rte_ring_enqueue(rdma_send_ring, (void *)now_free)))) {
            DOCA_LOG_WARN("RDMA send ring full");
        }
        now_free = NULL;
    }
}

/* Rx thread main function */
static int
rdma_thread(void)
{
    int ret;
    unsigned lcore_id;
    struct ibv_send_wr *send_bad_wr;
    struct ibv_recv_wr *recv_bad_wr;
	struct rdma_send_msg_t *send_msg;
    struct rnet_read_addr_t *read_addr;

	lcore_id = rte_lcore_id();

	DOCA_LOG_INFO("RDMA thread started on lcore %u", lcore_id);

	while (!force_quit) {
        /* SEND */
        if (likely(sem_trywait(&(cb->send_sem)) == -1 && errno == EAGAIN)) {
            // SEND not completed
        } else {
            if(unlikely((ret = rte_ring_dequeue(rdma_send_ring, (void *)&send_msg)) == 0)) {
                rte_memcpy(cb->send_buf, send_msg->data, send_msg->size);
                cb->send_sgl.length = send_msg->size;
                rte_mempool_put(rdma_send_pool, send_msg);
                // DOCA_LOG_INFO("[RDMA] Post SEND");
                if(unlikely((ret = ibv_post_send(cb->qp, &(cb->sq_wr), &send_bad_wr)) < 0)) {
                    DOCA_LOG_ERR("Post SEND error: %d, stopped issuing SEND", ret);
                }
            }
            else {
                sem_post(&(cb->send_sem));  // release lock for next trywait
            }
        }

        /* RECV */
        if (likely(sem_trywait(&(cb->recv_sem)) == -1 && errno == EAGAIN)) {
            // RECV not completed
        } else {
            /* Handle this RECV */
            rdma_recv_handler();
            /* Post this RECV again */
            cb->recv_no++;
            if(unlikely(cb->recv_no >= RNET_NUM_RECV_BUF)) {
                cb->recv_no = 0;
            }
            // DOCA_LOG_INFO("[RDMA] Post RECV %d", cb->recv_no);
            if(unlikely((ret = ibv_post_recv(cb->qp, &(cb->rq_wr[cb->recv_no]), &recv_bad_wr)) < 0)){
                DOCA_LOG_ERR("Post RECV error: %d, stopped posting RECV", ret);
            }
        }

        /* READ */
        if (likely(sem_trywait(&(cb->rdma_sem)) == -1 && errno == EAGAIN)) {
            // READ not completed
        } else {
            /* Handle READ completion */
            if(unlikely(cb->rdma_flag)) {
                // By this time, CQ should not receive any more READ completion
                // because only 1 in-flight READ is issued. No contention on rdma_flag.

                // READ finished, flag raised by CQ thread
                rdma_read_handler();
                cb->rdma_flag = false;  // clear flag
            }
            
            /* Issue next READ */
            if(unlikely((ret = rte_ring_dequeue(rdma_read_ring, (void *)&read_addr)) == 0)) {
                cb->rdma_sgl.addr = (uint64_t)mempool_alloc(local_read_buf_mempool);
		        cb->rdma_sgl.lkey = cb->rread_mr->lkey;
		        cb->rdma_sq_wr.opcode = IBV_WR_RDMA_READ;
		        cb->rdma_sq_wr.wr.rdma.remote_addr = rte_be_to_cpu_64(read_addr->buf);
		        cb->rdma_sq_wr.wr.rdma.rkey = rte_be_to_cpu_32(read_addr->rkey);
		        cb->rdma_sq_wr.sg_list->length = rte_be_to_cpu_32(read_addr->size);
                now_reading.mid = rte_be_to_cpu_32(read_addr->mid);
                now_reading.rid = rte_be_to_cpu_32(read_addr->rid);
                now_reading.msg_id = rte_be_to_cpu_32(read_addr->msg_id);
                now_reading.addr = (void *)cb->rdma_sgl.addr;
                now_reading.size = cb->rdma_sq_wr.sg_list->length;
                now_reading.raddr = cb->rdma_sq_wr.wr.rdma.remote_addr;
                // DOCA_LOG_INFO("[RDMA] Post READ");
			    if(unlikely((ret = ibv_post_send(cb->qp, &(cb->rdma_sq_wr), &send_bad_wr)) < 0)) {
                    DOCA_LOG_ERR("Post READ error: %d, stopped issuing READ", ret);
                }
            }
            else {
                sem_post(&(cb->rdma_sem));  // release lock for next trywait
            }
        }
	}

    /* Stop threads */
    pthread_cancel(cb->cmthread);
    // pthread_cancel(cb->cqthread);

    /* Disconnect */
    rnet_disconnect(cb, (cb->server) ? cb->child_cm_id : cb->cm_id);

    return 0;
}

static inline int cq_event_handler(void)
{
	struct ibv_wc wc;
	int ret;
	int flushed = 0;

	while ((ret = ibv_poll_cq(cb->cq, 1, &wc)) == 1) {
		ret = 0;

		if (wc.status) {
			if (wc.status == IBV_WC_WR_FLUSH_ERR) {
				flushed = 1;
				continue;

			}
			fprintf(stderr,
				"cq completion failed status %d",
				wc.status);
			ret = -1;
			goto error;
		}

		switch (wc.opcode) {
		case IBV_WC_SEND:
			// DOCA_LOG_INFO("[CQ][EVENT] SEND completion");
			sem_post(&(cb->send_sem));
			break;

		case IBV_WC_RDMA_WRITE:
			// DOCA_LOG_INFO("[CQ][EVENT] WRITE completion");
			break;

		case IBV_WC_RDMA_READ:
			// DOCA_LOG_INFO("[CQ][EVENT] READ completion");
			cb->rdma_flag = true;
			sem_post(&(cb->rdma_sem));
			break;

		case IBV_WC_RECV:
			// DOCA_LOG_INFO("[CQ][EVENT] RECV %d completion", cb->recv_no);
			sem_post(&(cb->recv_sem));
			break;

		default:
			DOCA_LOG_INFO("unknown!!!!! completion");
			ret = -1;
			goto error;
		}
	}
	if (ret) {
		DOCA_LOG_ERR("poll error %d", ret);
		goto error;
	}
	return flushed;

error:
	cb->state = ERROR;
	return ret;
}

static int
rdma_cq_thread(void)
{   
    /* Let CQ thread init RDMA */
    // Which core(s) will the created pthread use?

    // int ret;

    // /* Setup RDMA link */
    // ret = rnet_init(&cb);
    // if(ret < 0) {
    //     DOCA_LOG_ERR("Failed to init RNET");
    //     return -1;
    // }

    // if(cb->server) {
    //     ret = rnet_server_init(cb, local_send_buf, LOCAL_SEND_BUF_SIZE, local_read_buf, LOCAL_READ_BUF_SIZE);
    // }
    // else {
    //     sleep(2);  // sleep for 2 seconds to ensure server listens first
    //     ret = rnet_client_init(cb, local_send_buf, LOCAL_SEND_BUF_SIZE, local_read_buf, LOCAL_READ_BUF_SIZE);
    // }
    // if(ret < 0) {
    //     DOCA_LOG_ERR("Failed to init RNET server/client");
    //     return -1;
    // }

    // if(cb->server) {
    //     ret = rnet_server_start(cb);
    // }
    // else {
    //     ret = rnet_client_start(cb);
    // }
    // if(ret < 0) {
    //     DOCA_LOG_ERR("Failed to start RNET server/client");
    //     return -1;
    // }

    // pthread_join(cb->cmthread, NULL);
    // pthread_join(cb->cqthread, NULL);

    // return 0;

    /* Run only CQ thread on this core */

    unsigned lcore_id;
    struct ibv_cq *ev_cq;
	void *ev_ctx;
    int ret;

    lcore_id = rte_lcore_id();
	DOCA_LOG_INFO("CQ thread started on lcore %u", lcore_id);

    while (!force_quit) {
		ret = ibv_get_cq_event(cb->channel, &ev_cq, &ev_ctx);
		if (ret) {
			DOCA_LOG_ERR("Failed to get cq event!");
			return -1;
		}
		if (ev_cq != cb->cq) {
			DOCA_LOG_ERR("Unknown CQ!");
			return -1;
		}
		ret = ibv_req_notify_cq(cb->cq, 0);
		if (ret) {
			DOCA_LOG_ERR("Failed to set notify!");
			return -1;
		}
		ret = cq_event_handler();
		ibv_ack_cq_events(cb->cq, 1);
		if (ret)
			return -1;
	}
    
    return 0;
}

static void
global_var_init(void)
{
    /* Set everything to 0 or NULL */

    sid = 0;
    num_mapper = 0;
    num_reducer = 0;
    max_write_task_size = 0;

    write_data_mmap = NULL;
    read_data_mmap = NULL;
    local_write_buf_mmap = NULL;
    local_send_buf_mmap = NULL;
    local_read_buf_mmap = NULL;
    local_wait_buf_mmap = NULL;

    ep = NULL;
    peer_addr = NULL;
    cc_dev = NULL;
    cc_dev_rep = NULL;

    local_write_buf = NULL;
    local_write_buf_mempool = NULL;
    local_send_buf = NULL;
    local_send_buf_mempool = NULL;
    local_read_buf = NULL;
    local_read_buf_mempool = NULL;
    local_wait_buf = NULL;
    local_wait_buf_mempool = NULL;
    remote_read_data = NULL;
    remote_read_data_size = 0;
    remote_read_data_mempool = NULL;

    dma_ring = NULL;
    work_ring = NULL;
    rdma_send_ring = NULL;
    rdma_read_ring = NULL;
    local_read_req_wait_ring = NULL;
    memset(read_aggr_ring, 0, sizeof(read_aggr_ring));

    cb = NULL;

    worker_cnt = 0;

    memset(read_aggr_hashmap, 0, sizeof(read_aggr_hashmap));
    memset(read_aggr_hashmap_trace, 0, sizeof(read_aggr_hashmap_trace));

    memset(&now_reading, 0, sizeof(struct rdma_now_reading_t));

    now_free = NULL;

    /* Initialize write mmap addr table */
    memset(write_mmap_addr_table, 0, sizeof(write_mmap_addr_table));

    /* Initialize local read request status table */
    memset(local_read_req_stat, 0, sizeof(local_read_req_stat));
    local_read_req_wnd_start = 0;

    /* Initialize rx read request waiting table */
    memset(&rx_read_req_wait_head, 0, sizeof(rx_read_req_wait_head));
}

static void
signal_handler(int signum)
{
	if (signum == SIGINT || signum == SIGTERM) {
		printf("\n\nSignal %d received, preparing to exit...\n",
				signum);
		force_quit = true;
	}
}

int
main(int argc, char **argv)
{
    int ret;
    doca_error_t result;
    int exit_status = EXIT_SUCCESS;
    unsigned int lcore_id, last_lcore_id, main_lcore_id;
    int i;
    struct ibv_recv_wr *bad_wr;

    /* DPDK EAL init */
    ret = rte_eal_init(argc, argv);
    if (ret < 0)
		rte_exit(EXIT_FAILURE, ":: invalid EAL arguments\n");
	argc -= ret;
	argv += ret;
    
    /* Register signal handler */
    force_quit = false;
	signal(SIGINT, signal_handler);
	signal(SIGTERM, signal_handler);

    /* Check if we have enough cores */
	if (rte_lcore_count() < 3)
		rte_exit(EXIT_FAILURE, "Error, This application needs at "
				"least 3 logical cores to run:\n"
				"1 lcore for scheduler\n"
				"1 lcore for RDMA network\n"
				"and at least 1 lcore for worker threads\n");

    /* Create DOCA logger */
    result = doca_log_create_standard_backend();
    if(result != DOCA_SUCCESS){
        rte_eal_cleanup();
        return EXIT_FAILURE;
    }

    global_var_init();

    // CC using pf0 at 01:00.0, pf0hpf at 03:00.0

    /* Init DPDK port */
    ret = dpdk_init();
    if(ret < 0) {
        DOCA_LOG_ERR("Failed to initiate DPDK objects");
        rte_eal_cleanup();
		return EXIT_FAILURE;
    }

    /* Init DOCA CC */
    result = cc_init_with_rep(&ep, &cc_dev, &cc_dev_rep, "03:00.0", "01:00.0");
    if(result != DOCA_SUCCESS){
        DOCA_LOG_ERR("Failed to initiate Comm Channel");
        rte_eal_cleanup();
		return EXIT_FAILURE;
    }
    DOCA_LOG_INFO("CC initiated");

    /* Init DMA objects */
    result = dma_init(&state);
    if(result != DOCA_SUCCESS){
        DOCA_LOG_ERR("Failed to initiate DMA state");
		exit_status = EXIT_FAILURE;
        goto spark_dma_dpu_main_destroy;
    }
    DOCA_LOG_INFO("DMA initiated");

    ret = local_init();
    if(ret < 0) {
        DOCA_LOG_ERR("Failed to init local instances");
        exit_status = EXIT_FAILURE;
        goto spark_dma_dpu_main_destroy;
    }
    DOCA_LOG_INFO("Local instances initiated");

    /* Create local mempool */
    result = core_mmap_create_by_addr(local_write_buf, LOCAL_WRITE_BUF_SIZE, state.dev, DOCA_ACCESS_LOCAL_READ_WRITE, &local_write_buf_mmap);
    if(result != DOCA_SUCCESS){
        DOCA_LOG_ERR("Failed to create local write buf mmap");
		exit_status = EXIT_FAILURE;
        goto spark_dma_dpu_main_destroy;
    }
    result = core_mmap_create_by_addr(local_send_buf, LOCAL_SEND_BUF_SIZE, state.dev, DOCA_ACCESS_LOCAL_READ_WRITE, &local_send_buf_mmap);
    if(result != DOCA_SUCCESS){
        DOCA_LOG_ERR("Failed to create local send buf mmap");
		exit_status = EXIT_FAILURE;
        goto spark_dma_dpu_main_destroy;
    }
    result = core_mmap_create_by_addr(local_read_buf, LOCAL_READ_BUF_SIZE, state.dev, DOCA_ACCESS_LOCAL_READ_WRITE, &local_read_buf_mmap);
    if(result != DOCA_SUCCESS){
        DOCA_LOG_ERR("Failed to create local read buf mmap");
		exit_status = EXIT_FAILURE;
        goto spark_dma_dpu_main_destroy;
    }
    result = core_mmap_create_by_addr(local_wait_buf, LOCAL_WAIT_BUF_SIZE, state.dev, DOCA_ACCESS_LOCAL_READ_WRITE, &local_wait_buf_mmap);
    if(result != DOCA_SUCCESS){
        DOCA_LOG_ERR("Failed to create local wait buf mmap");
		exit_status = EXIT_FAILURE;
        goto spark_dma_dpu_main_destroy;
    }
    DOCA_LOG_INFO("Local mmaps created");

    ret = rnet_init(&cb);
    if(ret < 0) {
        DOCA_LOG_ERR("Failed to init RNET");
        exit_status = EXIT_FAILURE;
        goto spark_dma_dpu_main_destroy;
    }

    if(cb->server) {
        ret = rnet_server_init(cb, local_send_buf, LOCAL_SEND_BUF_SIZE, local_read_buf, LOCAL_READ_BUF_SIZE);
    }
    else {
        sleep(2);  // sleep for 2 seconds to ensure server listens first
        ret = rnet_client_init(cb, local_send_buf, LOCAL_SEND_BUF_SIZE, local_read_buf, LOCAL_READ_BUF_SIZE);
    }
    if(ret < 0) {
        DOCA_LOG_ERR("Failed to init RNET server/client");
        exit_status = EXIT_FAILURE;
        goto spark_dma_dpu_main_destroy;
    }

    /* Post RECV to receive requests */
    for(i = 0; i < RNET_NUM_RECV_BUF; i++) {
		ret = ibv_post_recv(cb->qp, &(cb->rq_wr[i]), &bad_wr);
		if (ret) {
			DOCA_LOG_ERR("ibv_post_recv %d failed: %d", i, ret);
			return ret;
		}
	}

    last_lcore_id = get_last_lcore_id();
	main_lcore_id = rte_get_main_lcore();
    lcore_id = 0;

    for (lcore_id = 0; lcore_id <= get_previous_lcore_id(last_lcore_id); lcore_id++)
		if (rte_lcore_is_enabled(lcore_id) && lcore_id != main_lcore_id) {
            rte_eal_remote_launch((lcore_function_t *)rdma_cq_thread, NULL,
					lcore_id);
            break;
        }

    if(cb->server) {
        ret = rnet_accept(cb);
    }
    else {
        ret = rnet_connect_client(cb);
    }
	if (ret) {
		DOCA_LOG_ERR("RDMA accept/connect error %d", ret);
		exit_status = EXIT_FAILURE;
        goto spark_dma_dpu_main_destroy;
	}

    /* Listen to host connection */
    result = cc_server_listen(ep, "SPARK_DPU", &peer_addr);
    if(result != DOCA_SUCCESS){
        DOCA_LOG_ERR("Failed to connect with host");
		exit_status = EXIT_FAILURE;
        goto spark_dma_dpu_main_destroy;
    }
    DOCA_LOG_INFO("Host connected");
    
    /* Construct host mmap */
    result = agent_init();
    if(result != DOCA_SUCCESS){
        DOCA_LOG_ERR("Failed to initiate agent objects");
		exit_status = EXIT_FAILURE;
        goto spark_dma_dpu_main_destroy;
    }
    DOCA_LOG_INFO("Agent objects initiated");

    /* Construct host mmap */
    result = spark_init();
    if(result != DOCA_SUCCESS){
        DOCA_LOG_ERR("Failed to initiate spark objects");
		exit_status = EXIT_FAILURE;
        goto spark_dma_dpu_main_destroy;
    }
    DOCA_LOG_INFO("Spark initiated");

	/* Start worker_thread() on all the available worker cores but the last 2 */
	for (lcore_id++; lcore_id <= get_previous_lcore_id(last_lcore_id); lcore_id++)
		if (rte_lcore_is_enabled(lcore_id) && lcore_id != main_lcore_id) {
			rte_eal_remote_launch((lcore_function_t *)worker_thread, (void *)worker_cnt,
					lcore_id);
            worker_cnt++;
        }

    /* Start RDMA network thread */
    rte_eal_remote_launch((lcore_function_t *)rdma_thread, NULL,
				last_lcore_id);

    /* Start scheduler_thread() on main lcore */
    scheduler_thread(NULL);

    /* Wait for lcores on completion */
    RTE_LCORE_FOREACH_WORKER(lcore_id) {
		if (rte_eal_wait_lcore(lcore_id) < 0)
			return -1;
	}
    
spark_dma_dpu_main_destroy:

    DOCA_LOG_INFO("Cleanup resources...");

    /* Destroy Comm Channel */
    cc_destroy(ep, peer_addr, cc_dev, cc_dev_rep);

    /* Destroy local mmap */
    if(write_data_mmap){
        result = doca_mmap_destroy(write_data_mmap);
        if(result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to destroy host write data mmap: %s", doca_get_error_string(result));
            exit_status = EXIT_FAILURE;
        }
    }
    if(read_data_mmap){
        result = doca_mmap_destroy(read_data_mmap);
        if(result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to destroy host read data mmap: %s", doca_get_error_string(result));
            exit_status = EXIT_FAILURE;
        }
    }
    if(local_write_buf_mmap){
        result = doca_mmap_destroy(local_write_buf_mmap);
        if(result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to destroy local write buf mmap: %s", doca_get_error_string(result));
            exit_status = EXIT_FAILURE;
        }
    }
    if(local_send_buf_mmap){
        result = doca_mmap_destroy(local_send_buf_mmap);
        if(result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to destroy local send buf mmap: %s", doca_get_error_string(result));
            exit_status = EXIT_FAILURE;
        }
    }
    if(local_read_buf_mmap){
        result = doca_mmap_destroy(local_read_buf_mmap);
        if(result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to destroy local read buf mmap: %s", doca_get_error_string(result));
            exit_status = EXIT_FAILURE;
        }
    }
    if(local_wait_buf_mmap){
        result = doca_mmap_destroy(local_wait_buf_mmap);
        if(result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to destroy local wait buf mmap: %s", doca_get_error_string(result));
            exit_status = EXIT_FAILURE;
        }
    }

    if(cb) {
        if(cb->server) {
            rnet_server_destroy(cb);
            rnet_destroy(&cb);
        }
        else {
            rnet_client_destroy(cb);
            rnet_destroy(&cb);
        }
    }

    /* Free memory */
    if(local_write_buf) {
        free(local_write_buf);
    }
    if(local_send_buf) {
        free(local_send_buf);
    }
    if(local_read_buf) {
        free(local_read_buf);
    }
    if(local_wait_buf) {
        free(local_wait_buf);
    }

    for(i = 0; i < LOCAL_READ_REQ_WND_SIZE; i++) {
        hashmap_delete(read_aggr_hashmap[i]);
        read_aggr_hashmap[i] = NULL;
    }

    /* Destroy locks */
    sem_destroy(&write_mmap_addr_table_lock);
    sem_destroy(&rx_read_req_wait_lock);
    sem_destroy(&dbg_print_lock);  // DELETETHIS

	/* Destroy DMA objects */
	dma_destroy_core_objects(&state);

    /* DPDK EAL cleanup */
    rte_eal_cleanup();

    DOCA_LOG_INFO("Done");

	return exit_status;
}