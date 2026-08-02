#include <stdlib.h>
#include <stdbool.h>
#include <signal.h>
#include <sys/ipc.h>
#include <sys/msg.h>

#include <doca_error.h>
#include <doca_log.h>

#include "spark_dma_agent.h"
#include "shm_common.h"
#include "cc_msg.h"
#include "cc_common.h"
#include "doca_core_common.h"
#include "dma_common.h"

DOCA_LOG_REGISTER(SPARK_DMA_AGENT);

volatile bool force_quit = false;

static inline int ipc_buf_to_send_cc_msg(void *buf, int num_msg) {
    doca_error_t result;
    char *msg_addr = (char *)buf;
    int *msg_type;
    size_t msg_size;
    int counter = num_msg;
    struct msg_init_t *msg_init;
    struct msg_write_t *msg_write;
    struct msg_read_t *msg_read;

    if(counter < 0) {
        DOCA_LOG_ERR("IPC buf has num_msg < 0");
        return -1;
    }

    memset(&ipc_batch_result, 0, sizeof(ipc_batch_result));

    while(counter--) {
        msg_type = (int *)msg_addr;

        /* Calculate msg_size according to msg_type */
        switch (*msg_type)
        {
        case MSG_TYPE_INIT:
            ipc_batch_result.num_init++;
            msg_size = sizeof(struct msg_init_t);
            break;
        case MSG_TYPE_WRITE:
            ipc_batch_result.num_write++;
            msg_write = (struct msg_write_t *)msg_addr;
            msg_size = sizeof(struct msg_write_t) + msg_write->num_task * sizeof(struct write_task_t);
            break;
        case MSG_TYPE_READ:
            ipc_batch_result.num_read++;
            msg_read = (struct msg_read_t *)msg_addr;
            msg_size = sizeof(struct msg_read_t) + msg_read->num_task * sizeof(struct read_task_t);
            break;
        default:
            DOCA_LOG_ERR("Invalid IPC msg type");
            return -1;
            break;
        }

        /* Simply forward the message, because addresses of Spark and Agent are the same */
        result = cc_send_msg(ep, (void *)msg_addr, msg_size, &peer_addr);
        if(result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to forward ipc msg to CC: %s", doca_get_error_string(result));
        }

        msg_addr += msg_size;
    }

    return 0;
}

int agent_thread(void *args) {
    int ret = 0;
    doca_error_t result;
    void *msg;
    ssize_t msg_size;
    size_t msg_len;
    int *msg_type;
    struct msg_ipc_init_t *msg_ipc_init;
    struct msg_ipc_batch_t *msg_ipc_batch;

    msg = malloc(MSGMAX >= CC_MAX_MSG_SIZE ? MSGMAX : CC_MAX_MSG_SIZE);

    DOCA_LOG_INFO("Entered agent thread loop");

    while(!force_quit) {
        /* Check for IPC messages */
        /* Forward msg_init and messages in msg_batch to DPU */
        if((msg_size = msgrcv(msgid_rcv, (void *)msg, MSGMAX, 0, IPC_NOWAIT) > 0)) {
            msg_type = (int *)msg;
            switch (*msg_type)
            {
            case MSG_TYPE_IPC_NOTIFY:
                /* Receiving this message indicate that Spark doesn't know the addresses of shared memory */
                /* Usually due to the start/restart of Spark worker thread */
                msg_ipc_init = (struct msg_ipc_init_t *)msg;
                msg_ipc_init->type = MSG_TYPE_IPC_INIT;
                msg_ipc_init->write_data_base = write_data;
                msg_ipc_init->read_data_base = read_data;
                msg_ipc_init->ipc_data_base = ipc_data;
                while(unlikely(ret = msgsnd(msgid_snd, msg, sizeof(struct msg_ipc_init_t), IPC_NOWAIT)) < 0) {
                    DOCA_LOG_WARN("MSG_IPC_INIT response unsuccessful, try again...");
                }
                DOCA_LOG_INFO("Responded Spark with MSG_IPC_INIT");
                break;
            case MSG_TYPE_INIT:
                /* Simply forward */
                result = cc_send_msg(ep, msg, sizeof(struct msg_init_t), &peer_addr);
                if(result != DOCA_SUCCESS) {
                    DOCA_LOG_ERR("Forward MSG_INIT failed");
                }
                DOCA_LOG_INFO("Forwarded MSG_INIT");
                break;
            case MSG_TYPE_IPC_BATCH:
                /* Messages are stored in ipc_data region */
                msg_ipc_batch = (struct msg_ipc_batch_t *)msg;
                ret = ipc_buf_to_send_cc_msg(msg_ipc_batch->addr, msg_ipc_batch->num_msg);
                if(ret < 0) {
                    DOCA_LOG_ERR("Forward batch messages failed");
                    break;
                }
                DOCA_LOG_INFO("Forwarded %d messages from %p : INIT %d WRITE %d READ %d",
                    msg_ipc_batch->num_msg, msg_ipc_batch->addr,
                    ipc_batch_result.num_init, ipc_batch_result.num_write, ipc_batch_result.num_read);
                break;
            default:
                DOCA_LOG_WARN("IPC received invalid message");
                break;
            }
        }

        /* Check for DOCA CC messages */
        /* Forward MSG_WAIT to Spark */
        if((result = doca_comm_channel_ep_recvfrom(ep, msg, &msg_len,
            DOCA_CC_MSG_FLAG_NONE, &peer_addr)) == DOCA_SUCCESS) {
                msg_type = (int *)msg;
                if(*msg_type != MSG_TYPE_WAIT) {
                    DOCA_LOG_WARN("CC received message type that is not MSG_WAIT");
                    continue;
                }
                /* Forward MSG_WAIT */
                while(unlikely((ret = msgsnd(msgid_snd, msg, msg_len, IPC_NOWAIT)) < 0)) {
                    DOCA_LOG_WARN("MSG_WAIT forward unsuccessful, try again...");
                }
                DOCA_LOG_INFO("Forwarded a MSG_WAIT");
        }
        else if(unlikely(result != DOCA_ERROR_AGAIN)) {
            DOCA_LOG_ERR("CC recv error: %s", doca_get_error_string(result));
        }
    }
    
    free(msg);

    return ret;
}

static int global_var_reset(void) {
    write_data = NULL;
    read_data = NULL;
    ipc_data = NULL;
    
    write_mmap = NULL;
    read_mmap = NULL;

    ep = NULL;
    peer_addr = NULL;
    cc_dev = NULL;
    dev = NULL;

    msgid_snd = 0;
    msgid_rcv = 0;

    memset(&ipc_batch_result, 0, sizeof(ipc_batch_result));
    memset(&ipc_batch_result_total, 0, sizeof(ipc_batch_result_total));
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

int main(int argc, char *argv[]) {
    /* This app is written in DOCA APP style with DOCA logging */
    doca_error_t result;
    int ret = 0;
    const void *export_desc = NULL;
    size_t export_desc_len;

    /* Create DOCA logger */
    result = doca_log_create_standard_backend();
    if(result != DOCA_SUCCESS){
        return EXIT_FAILURE;
    }

    global_var_reset();

    // CC using pf0 at 01:00.0, pf0hpf at 03:00.0

    /* Init DOCA CC */
    result = cc_init(&ep, &cc_dev, "01:00.0");
    if(result != DOCA_SUCCESS){
        DOCA_LOG_ERR("Failed to initiate Comm Channel");
		return EXIT_FAILURE;
    }
    DOCA_LOG_INFO("CC initiated");
    
    /* Open DMA device */
    result = dma_open_device(&dev);
    if(result != DOCA_SUCCESS){
        DOCA_LOG_ERR("Failed to open device");
		ret = EXIT_FAILURE;
        goto resource_destroy;
    }
    DOCA_LOG_INFO("DMA dev opened"); 

    /* Open shared memory */
    ret = shm_create_by_key(SHM_KEY_WRITE, HOST_WRITE_MMAP_SIZE, &write_data, &write_id);
    if(ret < 0) {
        DOCA_LOG_ERR("shm write_data create failed");
        ret =  EXIT_FAILURE;
        goto resource_destroy;
    }
    ret = shm_create_by_key(SHM_KEY_READ, HOST_READ_MMAP_SIZE, &read_data, &read_id);
    if(ret < 0) {
        DOCA_LOG_ERR("shm read_data create failed");
        ret =  EXIT_FAILURE;
        goto resource_destroy;
    }
    ret = shm_create_by_key(SHM_KEY_IPC, HOST_IPC_DATA_SIZE, &ipc_data, &ipc_id);
    if(ret < 0) {
        DOCA_LOG_ERR("shm ipc_data create failed");
        ret =  EXIT_FAILURE;
        goto resource_destroy;
    }
    DOCA_LOG_INFO("Shared memory created: write %p read %p ipc %p", write_data, read_data, ipc_data);

    /* Register DOCA mmap for DMA */
    result = core_mmap_create_by_addr(write_data, HOST_WRITE_MMAP_SIZE, dev, DOCA_ACCESS_DPU_READ_WRITE, &write_mmap);
    if(result != DOCA_SUCCESS){
        DOCA_LOG_ERR("Failed to create write data mmap");
		ret = EXIT_FAILURE;
        goto resource_destroy;
    }
    result = core_mmap_create_by_addr(read_data, HOST_READ_MMAP_SIZE, dev, DOCA_ACCESS_DPU_READ_WRITE, &read_mmap);
    if(result != DOCA_SUCCESS){
        DOCA_LOG_ERR("Failed to create read data mmap");
		ret = EXIT_FAILURE;
        goto resource_destroy;
    }
    DOCA_LOG_INFO("DOCA mmaps created");

    /* Try connect to DPU */
    result = cc_client_connect(ep, "SPARK_DPU", &peer_addr);
    if(result != DOCA_SUCCESS){
        DOCA_LOG_ERR("Failed to connect with DPU");
		ret = EXIT_FAILURE;
        goto resource_destroy;
    }
    DOCA_LOG_INFO("DPU connected");

    /* Export mmaps to DPU */
    result = doca_mmap_export_dpu(write_mmap, dev, &export_desc, &export_desc_len);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to export DOCA mmap: %s", doca_get_error_string(result));
		return result;
	}
    result = cc_send_msg(ep, export_desc, export_desc_len, &peer_addr);
    if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to send desc: %s", doca_get_error_string(result));
		return result;
	}
    export_desc = NULL;
    result = doca_mmap_export_dpu(read_mmap, dev, &export_desc, &export_desc_len);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to export DOCA mmap: %s", doca_get_error_string(result));
		return result;
	}
    result = cc_send_msg(ep, export_desc, export_desc_len, &peer_addr);
    if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to send desc: %s", doca_get_error_string(result));
		return result;
	}  
    DOCA_LOG_INFO("DOCA mmaps exported and sent to DPU");

    /* Open IPC channel */
    msgid_snd = msgget((key_t)IPC_KEY_SPARK, 0666 | IPC_CREAT);
    if(msgid_snd < 0) {
        DOCA_LOG_ERR("Open send ipc channel (IPC_SPARK) failed");
    }
    msgid_rcv = msgget((key_t)IPC_KEY_AGENT, 0666 | IPC_CREAT);
    if(msgid_rcv < 0) {
        DOCA_LOG_ERR("Open recv ipc channel (IPC_KEY_AGENT) failed");
    }
    DOCA_LOG_INFO("IPC msg queues initialized");

    /* Register signal handler */
    force_quit = false;
	signal(SIGINT, signal_handler);
	signal(SIGTERM, signal_handler);

    /* Start threads */
    ret = agent_thread(NULL);
    if(ret < 0) {
        DOCA_LOG_INFO("Agent thread exit abnormally with code %d", ret);
    }

resource_destroy:
    DOCA_LOG_INFO("Cleanup resources...");

    /* Destroy Comm Channel */
    cc_destroy(ep, peer_addr, cc_dev, NULL);

    /* Destroy mmap */
    if(write_mmap){
        result = doca_mmap_destroy(write_mmap);
        if(result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to destroy write_mmap: %s", doca_get_error_string(result));
            ret = EXIT_FAILURE;
        }
    }
    if(read_mmap){
        result = doca_mmap_destroy(read_mmap);
        if(result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to destroy read_mmap: %s", doca_get_error_string(result));
            ret = EXIT_FAILURE;
        }
    }

    /* Free shared memory */
    if(write_data) {
        ret = shm_delete_by_key(SHM_KEY_WRITE, write_data, write_id);
        if(ret < 0) {
            DOCA_LOG_ERR("Failed to free write_data shared memory");
        }
        write_data = NULL;
    }
    if(read_data) {
        ret = shm_delete_by_key(SHM_KEY_READ, read_data, read_id);
        if(ret < 0) {
            DOCA_LOG_ERR("Failed to free read_data shared memory");
        }
        read_data = NULL;
    }
    if(ipc_data) {
        ret = shm_delete_by_key(SHM_KEY_IPC, ipc_data, ipc_id);
        if(ret < 0) {
            DOCA_LOG_ERR("Failed to free ipc_data shared memory");
        }
        ipc_data = NULL;
    }

    /* Free msg queues */
    if ((ret = msgctl(msgid_snd, IPC_RMID, NULL)) == -1) {
        DOCA_LOG_ERR("Failed to free IPC send queue, msgid %d, error code %d", msgid_snd, ret);
    }
    if ((ret = msgctl(msgid_rcv, IPC_RMID, NULL)) == -1) {
        DOCA_LOG_ERR("Failed to free IPC receive queue, msgid %d, error code %d", msgid_snd, ret);
    }

    /* Destroy DMA dev */
    if(dev){
        result = doca_dev_close(dev);
        if(result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to close dev: %s", doca_get_error_string(result));
            ret = EXIT_FAILURE;
        }
    }

    DOCA_LOG_INFO("Done");
    return ret;
}