#ifndef __RNET_H__
#define __RNET_H__

#include <pthread.h>
#include <semaphore.h>

#include <rdma/rdma_cma.h>

#include <rte_byteorder.h>

/* Pre-defined params */

/* Working mode, 0 client, 1 server */
#define RNET_MODE 1
/* Network addresses */
#define RNET_CLIENT_ADDR "192.168.200.5"
#define RNET_SERVER_ADDR "192.168.200.6"

/* RDMACM link state */
enum rnet_state {
	IDLE = 1,
	CONNECT_REQUEST,
	ADDR_RESOLVED,
	ROUTE_RESOLVED,
	CONNECTED,
	DISCONNECTED,
	ERROR
};

/* SEND/RECV message types */
enum rnet_msg_type_t {
	RNET_MSG_NOP = 1000,
	RNET_MSG_REQUEST,
	RNET_MSG_RESPONSE,
	RNET_MSG_FREE
};

/* All messages in NBO */

/* Request, followed by some read tasks */
struct rnet_request_t {
	rte_be32_t msg_type;
	rte_be32_t msg_id;
	rte_be32_t task_num;
} __rte_packed;

/* Read request, block required from peer */
struct rnet_read_task_t {
	rte_be32_t mid;
	rte_be32_t rid;
} __rte_packed;

/* Response, followed by some read addrs */
struct rnet_response_t {
	rte_be32_t msg_type;
	rte_be32_t addr_num;
} __rte_packed;

/* Read addr, remote addr info */
struct rnet_read_addr_t {
	rte_be32_t mid;
	rte_be32_t rid;
	rte_be32_t msg_id;
	rte_be64_t buf;  // remote address
    rte_be32_t rkey;
    rte_be32_t size;
} __rte_packed;

/* Free, followed by peer address that should be freed */
struct rnet_free_info_t {
	rte_be32_t msg_type;
	rte_be32_t addr_num;
} __rte_packed;

/* RDMACM & IB params */

/* QP size */
#define RNET_SQ_DEPTH 16
#define RNET_RQ_DEPTH 4096

/* Size of SEND/RECV buffer */
#define RNET_MEMBUF_SIZE 4096

/* Create QP not via RDMACM */
#define RNET_SELF_CREATE_QP 0

/* Number of RECV buffers */
#define RNET_NUM_RECV_BUF 4096

/*
 * Control block struct.
 */
struct rnet_cb {
    int server;  // RDMA server
    enum rnet_state state;  // current working state

	pthread_t cqthread;  // thread for poling CQ event

    /* IB struct */
	struct ibv_comp_channel *channel;
	struct ibv_cq *cq;
	struct ibv_pd *pd;
	struct ibv_qp *qp;

    /* Message Bufs */
    struct ibv_recv_wr rq_wr[RNET_NUM_RECV_BUF];	/* recv work request record */
	struct ibv_sge recv_sgl[RNET_NUM_RECV_BUF];	/* recv single SGE */
	char *recv_buf[RNET_NUM_RECV_BUF];
	struct ibv_mr *recv_mr[RNET_NUM_RECV_BUF];		/* MR associated with this buffer */
	sem_t recv_sem;
	int recv_no;

    struct ibv_send_wr sq_wr;	/* send work request record */
	struct ibv_sge send_sgl;
	char *send_buf;
	struct ibv_mr *send_mr;
	sem_t send_sem;

	struct ibv_send_wr rdma_sq_wr;	/* rdma work request record */
	struct ibv_sge rdma_sgl;	/* rdma single SGE */
	sem_t rdma_sem;
	bool rdma_flag;

	sem_t sem;  // for stateful control

	/* External mrs */
	struct ibv_mr *rsend_mr;
	struct ibv_mr *rread_mr;

	struct sockaddr_storage sin;
	struct sockaddr_storage ssource;
	rte_be16_t port;			/* dst port in NBO */

	/* CM stuff */
	pthread_t cmthread;
	struct rdma_event_channel *cm_channel;
	struct rdma_cm_id *cm_id;	/* connection on client side,*/
					/* listener on service side. */
	struct rdma_cm_id *child_cm_id;	/* connection on server side */
};

/* Common init */
int rnet_init(struct rnet_cb **in_cb);

/* Disconnect event */
int rnet_disconnect(struct rnet_cb *cb, struct rdma_cm_id *id);

/* Common clean resource */
int rnet_destroy(struct rnet_cb **cb);

/* Server init */
int rnet_server_init(struct rnet_cb *cb, char *rsend_buf, size_t rsend_buf_size,
	char *rread_buf, size_t rread_buf_size);

/* Server accept client connection 
	This function is the last function called upon server initialzation
	and should be called after server issued first RECV and started CQ thread.
	Reserved for custom CQ control.
*/
int rnet_accept(struct rnet_cb *cb);

/* Server issue RECV and start default CQ thread */
int rnet_server_start(struct rnet_cb *cb);

/* Server clean resource */
int rnet_server_destroy(struct rnet_cb *cb);

/* Client init */
int rnet_client_init(struct rnet_cb *cb, char *rsend_buf, size_t rsend_buf_size,
	char *rread_buf, size_t rread_buf_size);

/* Client connection 
	This function is the last function called upon client initialzation
	and should be called after client issued first RECV and started CQ thread.
	Reserved for custom CQ control.
*/
int rnet_connect_client(struct rnet_cb *cb);

/* Client issue RECV and start default CQ thread */
int rnet_client_start(struct rnet_cb *cb);

/* Client clean resource */
int rnet_client_destroy(struct rnet_cb *cb);

#endif  // __RNET_H__