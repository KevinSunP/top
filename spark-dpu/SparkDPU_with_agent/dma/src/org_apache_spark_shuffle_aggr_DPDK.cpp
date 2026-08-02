extern "C" {
    #include <fcntl.h>
    #include <stdio.h>
    #include <stdlib.h>
    #include <stdint.h>
    #include <string.h>
    #include <unistd.h>
    #include <stdbool.h>
    #include <sys/msg.h>
    #include <sys/ipc.h>
    #include <sys/stat.h>
    #include <sys/mman.h>
    #include <sys/types.h>
    #include <sys/types.h>
    #include <sys/ioctl.h>
    #include <arpa/inet.h>
    #include <sys/socket.h>
    #include <netinet/in.h>
    #include <pthread.h>
    #include <time.h>
    #include <sys/time.h>

    #include "org_apache_spark_shuffle_aggr_DPDK.h"
    #include "../common/log.h"
    #include "../common/mempool.h"
    #include "../common/shm_common.h"
    #include "../common/utils.h"
    #include "../common/cc_msg.h"
    #include "../common/BSPartitioner.h"
};
#include <queue>
#include <vector>
#include <map>
#include <mutex>

/* Select working mode and recompile */
#define MODE_REDUCE_OR_DISTINCT
// #define MODE_SORT
// #define MODE_DIRECT

/* Branch prediction */
#ifndef likely
#define likely(x)      __builtin_expect(!!(x), 1)
#endif
#ifndef unlikely
#define unlikely(x)    __builtin_expect(!!(x), 0)
#endif

/* MSG_WAIT buffer size */
/* NOTE: Exceeding this size will cause force reuse and possibly corruption of buffer */
#define MAX_NUM_MSG_WAIT 16384

/* Max shuffle states to record */
#define MAX_SHUFFLE 1

/* Range of keys for partitioning, used only in sort */
/* NOTE: This should be retrieved from Spark partitioner object */
#define NUM_KEYS 2147483647

/* Return a fake partition length to fool Spark for reducer placement */
#define MANUAL_PARTITION_LEN_LOCAL (128UL * SIZE_MB)
#define MANUAL_PARTITION_LEN_REMOTE (1UL * SIZE_KB)

/* Ensure that WRITE lauch after initall function returns */
volatile bool initall_ready;

/* MSG_FREE handler loop flag */
/* NOTE: Usually there is no need to quit */
volatile bool free_quit;

/* WRITE structures */

// WARNING: Only needed when FREE not working and reconstructing mempool for next shuffle
static std::mutex write_mutex;
// Current (mid, rid) WRITE blocks
static void *write_blocks[MAX_SHUFFLE][2 * MAX_MAPPER_PER_WORKER][2 * MAX_REDUCER_PER_WORKER];
// Record block length
static long write_lengths[MAX_SHUFFLE][2 * MAX_MAPPER_PER_WORKER][2 * MAX_REDUCER_PER_WORKER];
// Record next bid of new write blocks
static int write_bids[MAX_SHUFFLE][2 * MAX_MAPPER_PER_WORKER][2 * MAX_REDUCER_PER_WORKER];

/* Read structures */

// Mutex for assigning new lrid from key, because we can't reserver space for all keys
// NOTE: lrid is a JNI local reducer id: fetcher key <--> unique lrid
// This fetcher key is designed to identify different readers' calls, managed as global object in Scala
// It is also feasible to pass both sid and partition number to distinguish readers
// WARNING: Force assigning lrid == rid will cause lrid == rid != fetcher real rid
// Fine with reduce and distinct, NOT FINE WITH SORT!
static std::mutex read_mutex;
// Number of local reducers, for assigning new lrid from key
static int num_local_reduce[MAX_SHUFFLE] = {0};
// Translate key to lrid
static std::map<int, int> key_to_lrid[MAX_SHUFFLE];

/* MSG_WAIT structures */

// MSG_WAIT buffer
static struct msg_wait_t wait_msgs[MAX_NUM_MSG_WAIT];
// Mutex for MSG_WAIT buffer
static std::mutex wait_buffer_mutex;
// Number of WAIT msgs, frontier of MSG_WAIT buffer
static int num_wait_msg = 0;
// Record addresses of received MSG_WAIT of a reducer
static std::vector<struct msg_wait_t *> *lrid_waits[MAX_SHUFFLE];
// Total received MSG_WAIT number of a local reducer
static int lrid_total_wait[MAX_SHUFFLE][2 * MAX_REDUCER_PER_WORKER];
// Finished MSG_WAIT number of a local reducer
static int lrid_finished_wait[MAX_SHUFFLE][2 * MAX_REDUCER_PER_WORKER];

/* Block counters */

/* lrid finish counter */
// Total expected FIN number of a local reducer
static int lrid_total_fin;
// Finished FIN number of a local reducer
static int lrid_finished_fin[MAX_SHUFFLE][2 * MAX_REDUCER_PER_WORKER];
/* Local block counter, (mid, rid) granularity */
// Total received local block number of a reducer from a local mapper
static int wait_block_total_cnt[MAX_SHUFFLE][2 * MAX_MAPPER_PER_WORKER][2 * MAX_REDUCER_PER_WORKER];
// Finished local block number of a reducer from a local mapper
static int wait_block_finished_cnt[MAX_SHUFFLE][2 * MAX_MAPPER_PER_WORKER][2 * MAX_REDUCER_PER_WORKER];
/* Remote block counter, (rid) granularity */
// Total received remote block number of a reducer 
static int wait_remote_block_total_cnt[MAX_SHUFFLE][2 * MAX_REDUCER_PER_WORKER];
// Finished remote block number of a reducer 
static int wait_remote_block_finished_cnt[MAX_SHUFFLE][2 * MAX_REDUCER_PER_WORKER];

/* POSIX message queues */
static int msgid_snd;
static int msgid_rcv;
static int msgid_free;

/* POSIX shared memory regions */
static char *write_buf;
static int write_id;
static mempool_t *write_mempool;
static char *read_buf;
static int read_id;
static char *ipc_buf;
static int ipc_id;
static char *ipc_buf_front;  // IPC buffer write frontier
static std::mutex ipc_buf_mutex;  // IPC buffer write mutex

/* Global shuffle state */
/* Init in initall */
/* Update when new shuffle first call WRITE */
struct shuffle_state_t {
    int executor_id;
    int shuffle_id;  // NOTE: newest shuffle id
    int num_mapper;
    int num_reducer;
};
static struct shuffle_state_t shuffle_state;

/* Free */

static pthread_t free_thread;

static void * free_loop(void *arg) {
    char *buf = (char *)malloc(MSGMAX);
    struct msg_free_t *msg_free = (struct msg_free_t *)buf;
    void **msg_free_addrs = (void **)(msg_free + 1);
    int i;

    LOG_INFO("Entering MSG_FREE handler loop\n");

    while(!free_quit) {
        if(msgrcv(msgid_free, (void *)buf, MSGMAX, 0, IPC_NOWAIT) > 0) {
            for(i = 0; i < msg_free->addr_num; i++) {
                // LOG_DEBUG("Freed %p\n", msg_free_addrs[i]);
                mempool_free(write_mempool, msg_free_addrs[i]);
            }
            LOG_INFO("Freed %d blocks\n", msg_free->addr_num);
        }
    }

    free(buf);
    LOG_INFO("Leaving MSG_FREE handler loop\n");

    return NULL;
}

/* Write a message to ipc_buffer */
static inline void * ipc_buf_write(char *msg, size_t size) {
    std::lock_guard<std::mutex> lock(ipc_buf_mutex);
    if(unlikely(ipc_buf_front + size >= ipc_buf + HOST_IPC_DATA_SIZE)) {
        // NOTE: We assume that messages in the front are already handled
        LOG_WARN("Too many messages in IPC buffer: reset ipc_buf_front to ipc_buf\n");
        ipc_buf_front = ipc_buf;
    }
    void *ret = ipc_buf_front;
    memcpy(ipc_buf_front, msg, size);
    ipc_buf_front += size;
    
    return ret;
}

/* Get a new block and return its pointer */
static void *get_avail_write_block(int sid, int mid, int rid, int bid) {
    void *addr = mempool_alloc(write_mempool);
    if(unlikely(addr == NULL)) {
        LOG_ERRO("WRITE mempool has no available block\n");
        while(addr == NULL) {
            addr = mempool_alloc(write_mempool);
        }
    }

    struct block_metadata_t *block_meta = (struct block_metadata_t *)addr;
    block_meta->sid = sid;
    block_meta->mid = mid;
    block_meta->rid = rid;
    block_meta->size = 0;
    block_meta->num_kv = 0;
    block_meta->state = BLOCK_PARTITIONED;  // WRITE block
    block_meta->bid = bid;
    block_meta->flag = 0;  // clear the flag

    return addr;
}

/* Get (fetcher key --> lrid) mapping */
static inline int get_lrid_from_key(int sid, int key) {
    std::lock_guard<std::mutex> lock(read_mutex);
    auto it = key_to_lrid[sid].find(key);
    if (it == key_to_lrid[sid].end()) {
        /* WARNING: Force assign local reducer id, odd or even */
        int reduce_id = num_local_reduce[sid] * 2 + shuffle_state.executor_id;
        num_local_reduce[sid]++;
        LOG_INFO("Register new lrid: sid %d key %d lrid %d\n", sid, key, reduce_id);
        key_to_lrid[sid][key] = reduce_id;
        return reduce_id;
    }
    return it->second;
}

static inline struct msg_wait_t * get_msg_wait_from_lrid(int sid, int lrid) {
    std::lock_guard<std::mutex> lock(wait_buffer_mutex);
    if (lrid_finished_wait[sid][lrid] == lrid_total_wait[sid][lrid]) {
        return NULL;
    }
    return lrid_waits[sid][lrid][lrid_finished_wait[sid][lrid]++];
}

/* Change Key and Value from small endian to big endian */
/* NOTE: We actually use this as ntoh */
static inline void
kv_arr_hton(void *addr, int num_kv, int size)
{
    struct kv_pair_t *kv_arr = (struct kv_pair_t *)addr;
    int i = 0;

    if(num_kv == 0) {
        num_kv = size / sizeof(struct kv_pair_t);
    }

    for(i = 0; i < num_kv; i++) {
        kv_arr[i].key = htonl(kv_arr[i].key);
        kv_arr[i].val = htonl(kv_arr[i].val);
    }
}

/* BioSearch range partitioner */
static struct partitioner_t partitioner;

static void
get_partitioner(int num_keys, int num_reducer) {
    int *bound_arr = (int *)malloc((num_reducer - 1) * sizeof(int));
    int gap = num_keys / num_reducer;
    for(int i = 0; i < num_reducer - 1; i++) {
        bound_arr[i]= (i + 1) * gap;
    }

    init_partitioner(&partitioner, bound_arr, num_reducer - 1);
}

/* Open a logfile, attach name with time info */
static inline void
logfile_open(int log_level)
{
    char logName[100] = {0};

    /* Make logfile name*/
    struct timeval tv;               // 定义时间结构体（秒+微秒）
    gettimeofday(&tv, NULL);         // 获取精确时间（包含微秒）
    struct tm *tm_info;              // 定义时间结构体（年月日时分秒）
    tm_info = localtime(&tv.tv_sec); // 转换为本地时间结构体
    char time_str[24] = {0};               // 分配结果存储数组
    // 格式化前19个字符（YYYY-MM-DD_HH:mm:ss）
    strftime(time_str, sizeof(time_str), "%Y-%m-%d_%H:%M:%S", tm_info);
    // 追加毫秒部分（SSS）到字符串末尾
    int milliseconds = tv.tv_usec / 1000;  // 微秒转毫秒
    snprintf(time_str + 19, 5, ":%03d", milliseconds);  // 格式化追加
    sprintf(logName, "/home/sjq/target/ipcOutput/");
    strcpy(logName + 27, time_str);
    sprintf(logName + 50, ".txt");

    log_open(logName);
    set_log_level(log_level);
}

/* JNI function calls */

JNIEXPORT jint JNICALL 
Java_org_apache_spark_shuffle_aggr_DPDK_ipc_1init(
                                    JNIEnv * env, 
                                    jclass obj) {
    int ret;       

    /* Open IPC log file */
    logfile_open(LOG_LEVEL_INFO);

    LOG_INFO("Entering INIT\n");
    
    /* Open IPC channel */
    msgid_rcv = msgget((key_t)IPC_KEY_SPARK, 0666 | IPC_CREAT);
    if(msgid_rcv < 0) {
        LOG_ERRO("Open send ipc channel (IPC_SPARK) failed with errno %d\n", errno);
        return -1;
    }
    msgid_snd = msgget((key_t)IPC_KEY_AGENT, 0666 | IPC_CREAT);
    if(msgid_snd < 0) {
        LOG_ERRO("Open recv ipc channel (IPC_KEY_AGENT) failed with errno %d\n", errno);
        return -1;
    }
    msgid_free = msgget((key_t)IPC_KEY_FREE, 0666 | IPC_CREAT);
    if(msgid_free < 0) {
        LOG_ERRO("Open recv ipc channel (IPC_KEY_FREE) failed with errno %d\n", errno);
        return -1;
    }
    LOG_INFO("IPC msg queues initialized\n");

    /* Get shm addresses from Shuffle Agent */
    char msg[MSGMAX];
    struct msg_ipc_notify_t *msg_ipc_notify = (struct msg_ipc_notify_t *)msg;
    msg_ipc_notify->type = MSG_TYPE_IPC_NOTIFY;
    msgsnd(msgid_snd, msg, sizeof(struct msg_ipc_notify_t), IPC_NOWAIT);

    msgrcv(msgid_rcv, msg, MSGMAX, 0, 0);
    struct msg_ipc_init_t *msg_ipc_init = (struct msg_ipc_init_t *)msg;
    write_buf = (char *)msg_ipc_init->write_data_base;
    read_buf = (char *)msg_ipc_init->read_data_base;
    ipc_buf = (char *)msg_ipc_init->ipc_data_base;
    LOG_INFO("Buffer address received: write_buf %p read_buf %p ipc_buf %p\n", write_buf, read_buf, ipc_buf);

    /* Initialize shared memory */
    ret = shm_link_by_key(SHM_KEY_WRITE, HOST_WRITE_MMAP_SIZE, write_buf, &write_id);
    if(ret < 0) {
        LOG_ERRO("write buf shm link failed\n");
        return -1;
    }
    ret = shm_link_by_key(SHM_KEY_READ, HOST_READ_MMAP_SIZE, read_buf, &read_id);
    if(ret < 0) {
        LOG_ERRO("read buf shm link failed\n");
        return -1;
    }
    ret = shm_link_by_key(SHM_KEY_IPC, HOST_IPC_DATA_SIZE, ipc_buf, &ipc_id);
    if(ret < 0) {
        LOG_ERRO("ipc buf shm link failed\n");
        return -1;
    }
    ipc_buf_front = ipc_buf;
    LOG_INFO("Shared memory initialized\n");

    /* Reset flag for initall */
    initall_ready = false;

    LOG_INFO("Leaving INIT\n");
    return 0;
}


JNIEXPORT jint JNICALL 
Java_org_apache_spark_shuffle_aggr_DPDK_ipc_1initall(
                                    JNIEnv * env, 
                                    jclass obj, 
                                    jint executor_id, 
                                    jint shuffle_id, 
                                    jint num_mapper, 
                                    jint num_reducer) {
    /* Reset flag for initall, delay write call */
    initall_ready = false;

    LOG_INFO("Entering INITALL: executor_id %d, shuffle_id %d num_mapper %d num_reducer %d\n",
                executor_id, shuffle_id, num_mapper, num_reducer);

    /* Record shuffle states */
    shuffle_state.executor_id = executor_id;
    shuffle_state.shuffle_id = shuffle_id;
    shuffle_state.num_mapper = num_mapper;
    shuffle_state.num_reducer = num_reducer;

    /* Make MSG_INIT */
    struct msg_init_t *msg_init = (struct msg_init_t *)malloc(sizeof(struct msg_init_t));
    msg_init->type = MSG_TYPE_INIT;
    msg_init->eid = executor_id;
    msg_init->sid = shuffle_id;
    msg_init->num_mapper = num_mapper;
    msg_init->num_reducer = num_reducer;
    msg_init->max_write_size = MAX_BLOCK_SIZE;

    /* Send MSG_INIT */
    msgsnd(msgid_snd, msg_init, sizeof(struct msg_init_t), IPC_NOWAIT);
    LOG_INFO("MSG_INIT sent: eid %d sid %d num_mapper %d num_reducer %d max_write_size %lu\n",
        executor_id, shuffle_id, num_mapper, num_reducer, MAX_BLOCK_SIZE);
    
    /* Create WRITE mempool */
    mempool_create_by_addr(&write_mempool, write_buf, HOST_WRITE_MMAP_SIZE, MAX_BLOCK_SIZE);

    /* Init WRITE structures */
    memset(write_blocks, 0, sizeof(write_blocks));
    memset(write_lengths, 0, sizeof(write_lengths));
    memset(write_bids, 0, sizeof(write_bids));

    /* Init READ structures */
    memset(num_local_reduce, 0, sizeof(num_local_reduce));
    for(int i = 0; i < MAX_SHUFFLE; i++) {
        key_to_lrid[i].clear();
    }
    memset(wait_msgs, 0, sizeof(wait_msgs));
    num_wait_msg = 0;
    for(int i = 0; i < MAX_SHUFFLE; i++) {
        lrid_waits[i] = new std::vector<struct msg_wait_t *>[2 * MAX_REDUCER_PER_WORKER];
    }
    memset(lrid_total_wait, 0, sizeof(lrid_total_wait));
    memset(lrid_finished_wait, 0, sizeof(lrid_finished_wait));

    /* Reduce & Distinct */
    #ifdef MODE_REDUCE_OR_DISTINCT
    lrid_total_fin = num_mapper / 2 + 1;  // local mappers and 1 for remote aggregation
    #endif  // MODE_REDUCE_OR_DISTINCT
    /* Sort */
    #ifdef MODE_SORT
    lrid_total_fin = 1;  // 1 from DPU merge sort
    #endif  // MODE_SORT
    #ifdef MODE_DIRECT
    lrid_total_fin = num_mapper;  // all mappers
    #endif  // MODE_DIRECT

    memset(lrid_finished_fin, 0, sizeof(lrid_finished_fin));
    memset(wait_block_total_cnt, 0, sizeof(wait_block_total_cnt));
    memset(wait_block_finished_cnt, 0, sizeof(wait_block_finished_cnt));
    memset(wait_remote_block_total_cnt, 0, sizeof(wait_remote_block_total_cnt));
    memset(wait_remote_block_finished_cnt, 0, sizeof(wait_remote_block_finished_cnt));

    /* Launch MSG_FREE handler thread */
    free_quit = false;
    pthread_create(&free_thread, NULL, free_loop, NULL);

    /* Sort */
    #ifdef MODE_SORT
    get_partitioner(NUM_KEYS, shuffle_state.num_reducer);
    #endif  // MODE_SORT

    LOG_INFO("Leaving INITALL: executor_id %d, shuffle_id %d num_mapper %d num_reducer %d\n",
                executor_id, shuffle_id, num_mapper, num_reducer);

    initall_ready = true;
    return 0;
}

JNIEXPORT jint JNICALL Java_org_apache_spark_shuffle_aggr_DPDK_ipc_1clean
  (JNIEnv *env, jclass obj) {
    struct block_pointer *temp_block;

    LOG_INFO("Entering CLEAN\n");

    /* 
    NOTE: In our observation:
    (1) This step is called once every 3 shuffles.
    (2) No initall is called after the first initall.
    So, this function should clean TEMPERAL resource, rather than everything.
    */

    /* Delete all the resources allocated in ipc_init */
    
    // initall_ready = false;

    // mempool_destroy(&write_mempool);

    // memset(write_blocks, 0, sizeof(write_blocks));
    // memset(write_lengths, 0, sizeof(write_lengths));
    // memset(write_bids, 0, sizeof(write_bids));

    // memset(num_local_reduce, 0, sizeof(num_local_reduce));
    // for(int i = 0; i < MAX_SHUFFLE; i++) {
    //     key_to_lrid[i].clear();
    // }
    // memset(wait_msgs, 0, sizeof(wait_msgs));
    // num_wait_msg = 0;
    // for(int i = 0; i < MAX_SHUFFLE; i++) {
    //     delete[] lrid_waits[i];
    // }
    // memset(lrid_total_wait, 0, sizeof(lrid_total_wait));
    // memset(lrid_finished_wait, 0, sizeof(lrid_finished_wait));
    // lrid_total_fin = 0;
    // memset(lrid_finished_fin, 0, sizeof(lrid_finished_fin));
    // memset(wait_block_total_cnt, 0, sizeof(wait_block_total_cnt));
    // memset(wait_block_finished_cnt, 0, sizeof(wait_block_finished_cnt));
    // memset(wait_remote_block_total_cnt, 0, sizeof(wait_remote_block_total_cnt));
    // memset(wait_remote_block_finished_cnt, 0, sizeof(wait_remote_block_finished_cnt));

    // pthread_cancel(free_thread);
    
    LOG_INFO("Leaving CLEAN\n");
    return 0;
}


JNIEXPORT jint JNICALL Java_org_apache_spark_shuffle_aggr_DPDK_ipc_1write(JNIEnv *env, jclass obj, jint shuffle_id, jint map_id, jint num_partitions, jintArray kv, jint num) {
    while(!initall_ready) {usleep(10);}

    struct kv_pair_t *kv_pairs = (struct kv_pair_t*) env->GetIntArrayElements(kv, 0);
    int kv_num = num / 2;  // NOTE: num comes from kv counter, which counts both key and value
    int num_partition = shuffle_state.num_reducer;
    
    LOG_DEBUG("Entering WRITE: shuffle_id %d map_id %d num_partitions %d num %d\n", shuffle_id, map_id, num_partition, num);

    /* Prepare MSG_WRITE for full block */
    char *buf = (char *)malloc(sizeof(struct msg_write_t) + sizeof(struct write_task_t) + 1);
    struct msg_write_t *msg = (struct msg_write_t *)buf;
    struct write_task_t *tasks = (struct write_task_t *)(msg + 1);
    msg->type = MSG_TYPE_WRITE;
    msg->num_task = 1;
    size_t msg_size = sizeof(struct msg_write_t) + sizeof(struct write_task_t);

    /* Make MSG_IPC_BATCH */
    struct msg_ipc_batch_t msg_ipc_batch = {
        .type = MSG_TYPE_IPC_BATCH,
        .size = msg_size,
        .num_msg = 1
    };

    for (int i = 0; i < kv_num; i ++) {
        /* Find partition block */
        /* Reduce & Distinct */
        int partition = 0;
        #ifdef MODE_REDUCE_OR_DISTINCT
        partition = kv_pairs[i].key % num_partition;
        #endif  // MODE_REDUCE_OR_DISTINCT
        /* Sort */
        #ifdef MODE_SORT
        partition = get_partition(&partitioner, kv_pairs[i].key);
        #endif  // MODE_SORT
        if(unlikely((partition < 0) || (partition >= 2 * MAX_REDUCER_PER_WORKER))) {
            /* Prevent invalid access */
            partition = 0;
        }
        void *map_block = write_blocks[shuffle_id][map_id][partition];
        if(unlikely(map_block == NULL)) {
            map_block = get_avail_write_block(shuffle_id, map_id, partition, write_bids[shuffle_id][map_id][partition]++);
            write_blocks[shuffle_id][map_id][partition] = map_block;
            LOG_DEBUG("WRITE block (%d, %d, %d, %d) created @ %p\n",
                shuffle_id, map_id, partition, 0, map_block);
        }

        /* Get block data */
        struct block_metadata_t *block_meta = (struct block_metadata_t *)map_block;
        struct kv_pair_t *block_kv_arr = (struct kv_pair_t *)(block_meta + 1);

        /* Check if the block is full */
        if (unlikely(block_meta->num_kv == MAX_KV_PER_BLOCK)) {
            LOG_DEBUG("Multiple blocks for mid %d\n", map_id);
            write_lengths[shuffle_id][map_id][partition] += block_meta->size;

            /* Send a message write */
            tasks[0].addr = map_block;
            tasks[0].size = block_meta->size + sizeof(struct block_metadata_t);
            msg_ipc_batch.addr = ipc_buf_write(buf, msg_size);
            LOG_DEBUG("WRITE sent MSG_WRITE for full block (%d, %d, %d, %d) @ %p\n",
                block_meta->sid, block_meta->mid, block_meta->rid, block_meta->bid, map_block);
            msgsnd(msgid_snd, &msg_ipc_batch, sizeof(struct msg_ipc_batch_t), IPC_NOWAIT);

            /* Get a new block */
            map_block = get_avail_write_block(shuffle_id, map_id, partition, write_bids[shuffle_id][map_id][partition]++);
            write_blocks[shuffle_id][map_id][partition] = map_block;
            block_meta = (struct block_metadata_t *)map_block;
            block_kv_arr = (struct kv_pair_t *)(block_meta + 1);
            LOG_DEBUG("WRITE block (%d, %d, %d, %d) created @ %p\n",
                block_meta->sid, block_meta->mid, block_meta->rid, block_meta->bid, map_block);
        }

        /* Write kv_pair to block */
        block_kv_arr[block_meta->num_kv] = kv_pairs[i];
        block_meta->num_kv++;
        block_meta->size += sizeof(struct kv_pair_t);
        // LOG_DEBUG("WRITE key %d val %d block @ %016lx\n", kv_pairs[i].key, kv_pairs[i].val, (uintptr_t)map_block);
    }

    env->ReleaseIntArrayElements(kv, (jint*) kv_pairs, 0);
    free(buf);

    LOG_DEBUG("Leaving WRITE: shuffle_id %d map_id %d num_partitions %d num %d\n", shuffle_id, map_id, num_partition, num);
    return 0;
}

JNIEXPORT jlongArray JNICALL Java_org_apache_spark_shuffle_aggr_DPDK_ipc_1lengths(JNIEnv *env, jclass obj, jint shuffle_id, jint map_id, jint num_partitions) {
    jlongArray ret = env->NewLongArray(num_partitions);
    jlong *partition_lengths = new jlong[num_partitions];
    
    LOG_INFO("Entering LENGTH: shuffle_id %d map_id %d num_partitions %d\n", shuffle_id, map_id, num_partitions);
    
    /* Make MSG_WRITE */
    char *buf = (char *)malloc(1UL * SIZE_MB);
    struct msg_write_t *msg = (struct msg_write_t *)buf;
    struct write_task_t *tasks = (struct write_task_t *)(msg + 1);
    msg->type = MSG_TYPE_WRITE;
    msg->num_task = 0;

    // Iterate over all reducer partitions
    for (int rid = 0; rid < num_partitions; rid ++) {
        void *map_block = write_blocks[shuffle_id][map_id][rid];
        partition_lengths[rid] = write_lengths[shuffle_id][map_id][rid];  // length already sent

        if(map_block != NULL) {
            /* Send the final block */
            struct block_metadata_t *block_meta = (struct block_metadata_t *)map_block;
            block_meta->flag |= BLOCK_META_FLAG_FIN;
            partition_lengths[rid] += block_meta->size;

            /* Generate a new task */
            struct write_task_t *task = &tasks[msg->num_task];
            task->addr = map_block;
            task->size = block_meta->size + sizeof(struct block_metadata_t);
            msg->num_task ++;
            LOG_DEBUG("LENGTH added task: (%d, %d, %d, %d) @ %p size %d num_kv %d\n",
                shuffle_id, map_id, block_meta->rid, block_meta->bid, task->addr, task->size, block_meta->num_kv);
        }
        else {
            /* Send an empty block as FIN */
            map_block = get_avail_write_block(shuffle_id, map_id, rid, write_bids[shuffle_id][map_id][rid]++);
            struct block_metadata_t *block_meta = (struct block_metadata_t *)map_block;
            block_meta->flag |= BLOCK_META_FLAG_FIN;

            // Generate a new task
            struct write_task_t *task = &tasks[msg->num_task];
            task->addr = map_block;
            task->size = block_meta->size + sizeof(struct block_metadata_t);
            msg->num_task ++;
            LOG_DEBUG("LENGTH added empty task: (%d, %d, %d, %d) @ %p size %d num_kv %d\n",
                shuffle_id, map_id, block_meta->rid, block_meta->bid, task->addr, task->size, block_meta->num_kv);
        }
    }

    /* Store a MSG_WRITE in ipc_buf */
    size_t msg_size = sizeof(msg_write_t) + msg->num_task * sizeof(write_task_t);
    void *msg_addr = ipc_buf_write((char *)msg, msg_size);

    /* Send an IPC_BATCH messsage to Agent */
    char *ipc_msg = buf;
    struct msg_ipc_batch_t *msg_ipc_batch = (struct msg_ipc_batch_t *)ipc_msg;
    msg_ipc_batch->type = MSG_TYPE_IPC_BATCH;
    msg_ipc_batch->addr = msg_addr;
    msg_ipc_batch->size = msg_size;
    msg_ipc_batch->num_msg = 1;
    msgsnd(msgid_snd, ipc_msg, sizeof(struct msg_ipc_batch_t), IPC_NOWAIT);
    free(buf);

    /* WARNING: Manually change partition length to favor assigned local reducers */
    // for(int i = 0; i < num_partitions; i++) {
    //     if(i % 2 == shuffle_state.executor_id) {
    //         partition_lengths[i] = MANUAL_PARTITION_LEN_LOCAL;
    //     }
    //     else {
    //         partition_lengths[i] = MANUAL_PARTITION_LEN_REMOTE;
    //     }
    // }

    env->SetLongArrayRegion(ret, 0, num_partitions, partition_lengths);
    delete [] partition_lengths;

    LOG_INFO("Leaving LENGTH: shuffle_id %d map_id %d num_partitions %d\n", shuffle_id, map_id, num_partitions);
    return ret;
}

JNIEXPORT jbyteArray JNICALL Java_org_apache_spark_shuffle_aggr_DPDK_ipc_1wait(JNIEnv *env, jclass obj,
                                                                              jint shuffle_id, jint key) {
    int lrid;
    struct msg_wait_t *msg = NULL;
    char buf[MSGMAX];
    
    /* Get lrid that calls this wait */
    /* Reduce & Distinct */
    #ifdef MODE_REDUCE_OR_DISTINCT
    lrid = get_lrid_from_key(shuffle_id, key);
    #endif  // MODE_REDUCE_OR_DISTINCT
    /* Sort */
    #ifdef MODE_SORT
    lrid = key;
    #endif  // MODE_SORT

    LOG_DEBUG("Entering WAIT: shuffle_id %d key %d lrid %d\n", shuffle_id, key, lrid);

    /* Check if WAIT finished */
    if (lrid_finished_fin[shuffle_id][lrid] == lrid_total_fin) {
        LOG_INFO("Leaving WAIT by reaching expected FIN, returning NULL: shuffle_id %d key %d lrid %d\n", shuffle_id, key, lrid);
        return NULL;
    }

    while (msg == NULL) {
get_next_msg:
        /* Try to handle a MSG_WAIT from buffer */
        msg = get_msg_wait_from_lrid(shuffle_id, lrid);
        if(msg != NULL) {
            /* Found a MSG_WAIT to handle */
            break;
        }
        
        /* Try to receive a MSG_WAIT */
        if(msgrcv(msgid_rcv, (void *)buf, MSGMAX, 0, IPC_NOWAIT) < 0) {
            /* No message in queue, try again */
            continue;
        }

        /* Received a MSG_WAIT */
        if (unlikely(*(int *)buf != MSG_TYPE_WAIT)) {
            LOG_WARN("Unknown message type: %d\n", *(int *)buf);
            continue;
        }

        std::lock_guard<std::mutex> read_lock(wait_buffer_mutex);  // Lock wait buffer for insertion
        struct msg_wait_t *new_msg;
        new_msg = &wait_msgs[num_wait_msg];
        memcpy(new_msg, buf, sizeof(struct msg_wait_t));

        LOG_DEBUG("WAIT received MSG_WAIT: addr %p size %ld\n", new_msg->addr, new_msg->size);
        num_wait_msg++;
        if (unlikely(num_wait_msg == MAX_NUM_MSG_WAIT)) {
            // WARNING: We assume that messages in the front is already handled
            LOG_WARN("WAIT: Too many wait messages! Reset num_wait_msg to 0\n");
            num_wait_msg = 0;
        }
        struct block_metadata_t *block_meta = (struct block_metadata_t *)new_msg->addr;

        // Bring this msg_wait to the right lrid
        int new_msg_sid = block_meta->sid;
        int new_msg_lrid = block_meta->rid;
        lrid_waits[new_msg_sid][new_msg_lrid].push_back(new_msg);
        lrid_total_wait[new_msg_sid][new_msg_lrid] ++;

        LOG_DEBUG("WAIT updated: sid %d reduce_id %d WAIT (%d, %d) FIN (%d, %d)\n",
            new_msg_sid, new_msg_lrid, lrid_finished_wait[new_msg_sid][new_msg_lrid], lrid_total_wait[new_msg_sid][new_msg_lrid], lrid_finished_fin[new_msg_sid][new_msg_lrid], lrid_total_fin);
    }

    // Handle a MSG_WAIT of this reducer
    if (msg != NULL) {
        struct block_metadata_t *block_meta = (struct block_metadata_t *)msg->addr;
        int block_mid = block_meta->mid;
        int block_rid = block_meta->rid;
        block_state_t block_state = block_meta->state;
        int block_bid = block_meta->bid;
        unsigned int block_fin = block_meta->flag & BLOCK_META_FLAG_FIN;

        switch (block_state)
        {
        case BLOCK_LOCAL_AGGREGATE_DUMP:
        #ifdef MODE_DIRECT
        case BLOCK_REMOTE_AGGREGATE_DUMP:
        #endif  // MODE_DIRECT
            wait_block_finished_cnt[shuffle_id][block_mid][block_rid]++;
            if(unlikely(block_fin)) {
                wait_block_total_cnt[shuffle_id][block_mid][block_rid] = block_bid + 1;
                LOG_DEBUG("Local block sid %d mid %d rid %d has %d blocks\n",
                    shuffle_id, block_mid, block_rid, wait_block_total_cnt[shuffle_id][block_mid][block_rid]);
            }
            if(wait_block_finished_cnt[shuffle_id][block_mid][block_rid] == wait_block_total_cnt[shuffle_id][block_mid][block_rid]) {
                lrid_finished_fin[shuffle_id][lrid]++;
            }
            break;
        #ifndef MODE_DIRECT
        case BLOCK_REMOTE_AGGREGATE_DUMP:
        #endif  // MODE_DIRECT
            wait_remote_block_finished_cnt[shuffle_id][block_rid]++;
            if(unlikely(block_fin)) {
                wait_remote_block_total_cnt[shuffle_id][block_rid] = block_bid + 1;
                LOG_DEBUG("Remote aggregation sid %d rid %d has %d blocks\n",
                    shuffle_id, block_rid, wait_remote_block_total_cnt[shuffle_id][block_rid]);
            }
            if(wait_remote_block_finished_cnt[shuffle_id][block_rid] == wait_remote_block_total_cnt[shuffle_id][block_rid]) {
                lrid_finished_fin[shuffle_id][lrid]++;
            }
            break;
        default:
            LOG_WARN("WAIT received invalid state of block %d\n", block_state);
            break;
        }

        LOG_DEBUG("WAIT processed: sid %d lrid %d WAIT (%d/%d) FIN (%d/%d)\n",
            shuffle_id, lrid, lrid_finished_wait[shuffle_id][lrid], lrid_total_wait[shuffle_id][lrid], lrid_finished_fin[shuffle_id][lrid], lrid_total_fin);
        
        /* NOTE: Do not return an empty block unless all finished */
        if (msg->size == 0) {
            if(block_fin == 0) {
                LOG_WARN("WAIT received an empty block without FIN mark: (%d, %d, %d, %d)\n", shuffle_id, block_mid, block_rid, block_bid);
            }
            else {
                LOG_INFO("WAIT received an empty block with FIN mark: (%d, %d, %d, %d)\n", shuffle_id, block_mid, block_rid, block_bid);
            }

            if (lrid_finished_fin[shuffle_id][lrid] == lrid_total_fin) {
                /* This empty block is the last block, so returning NULL is fine */
                LOG_INFO("Leaving WAIT by reaching expected FIN by an empty block, returning NULL: shuffle_id %d key %d lrid %d\n", shuffle_id, key, lrid);
                return NULL;
            }
            else {
                msg = NULL;
                goto get_next_msg;
            }
        }
    }

    kv_arr_hton((char *)(msg->addr) + sizeof(struct block_metadata_t), 0, msg->size);

    jbyteArray ret = env->NewByteArray(msg->size);
    env->SetByteArrayRegion(ret, 0, msg->size, (const jbyte*)((char *)(msg->addr) + sizeof(struct block_metadata_t)));

    /* Generate a MSG_FREE to DPU */
    struct msg_free_t *msg_free = (struct msg_free_t *)malloc(sizeof(struct msg_free_t) + sizeof(void *));
    void **msg_free_addrs = (void **)(msg_free + 1);
    msg_free->type = MSG_TYPE_FREE;
    msg_free->addr_num = 1;
    msg_free_addrs[0] = msg->addr;
    msgsnd(msgid_snd, (void *)msg_free, sizeof(struct msg_free_t) + msg_free->addr_num * sizeof(void *), IPC_NOWAIT);
    free(msg_free);
    
    LOG_DEBUG("Leaving WAIT and returning a buffer: shuffle_id %d key %d lrid %d addr %p size %d\n", shuffle_id, key, lrid, msg->addr, msg->size);
    return ret;
}