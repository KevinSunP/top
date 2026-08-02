#ifndef __CC_MSG_H__
#define __CC_MSG_H__

#include <stdlib.h>
#include <stdint.h>

#define MSG_TYPE_INIT 1000
#define MSG_TYPE_WRITE 1001
#define MSG_TYPE_READ 1002
#define MSG_TYPE_WAIT 1003

/* Init */
struct msg_init_t {
    int type;
    int sid;
    int num_mapper;
    int num_reducer;
    size_t max_write_size;
};

/* Write */
struct msg_write_t {
    int type;
    int msg_id;
    int mid;
    int num_task;
};

struct write_task_t {
    void *addr;
    int rid;
    int num_kv;
};

/* Read */
struct msg_read_t {
    int type;
    uint32_t dst;
    int msg_id;
    int num_task;
};

struct read_task_t {
    int mid;
    int rid;
};

/* Wait */
struct msg_wait_t {
    int type;
    int msg_id;
    void *addr;
    size_t size;
};

#endif  // __CC_MSG_H__