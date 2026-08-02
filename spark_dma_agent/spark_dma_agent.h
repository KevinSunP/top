#ifndef __SPARK_DMA_AGNET_H__
#define __SPARK_DMA_AGENT_H__

#include <doca_comm_channel.h>
#include <doca_dev.h>
#include <doca_mmap.h>

#define likely(x)	__builtin_expect(!!(x), 1)
#define unlikely(x)	__builtin_expect(!!(x), 0)

static char *write_data;
static int write_id;
static char *read_data;
static int read_id;
static char *ipc_data;
static int ipc_id;

static struct doca_mmap *write_mmap;
static struct doca_mmap *read_mmap;

static struct doca_comm_channel_ep_t *ep;
static struct doca_comm_channel_addr_t *peer_addr;
static struct doca_dev *cc_dev;
static struct doca_dev *dev;

static int msgid_snd;
static int msgid_rcv;

struct ipc_batch_result_t {
    int num_init;
    int num_write;
    int num_read;
};
static struct ipc_batch_result_t ipc_batch_result;
static struct ipc_batch_result_t ipc_batch_result_total;

#endif  // __SPARK_DMA_AGENT_H__