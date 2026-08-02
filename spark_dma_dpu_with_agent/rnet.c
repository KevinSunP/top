#include <stdio.h>
#include <sys/socket.h>
#include <netdb.h>
#include <stdbool.h>

#include <doca_log.h>

#include "rnet.h"
#include "rdma_common.h"

DOCA_LOG_REGISTER(RNET)

/* Resolve address */
static int get_addr(char *dst, struct sockaddr *addr)
{
	struct addrinfo *res;
	int ret;

	ret = getaddrinfo(dst, NULL, NULL, &res);
	if (ret) {
		DOCA_LOG_ERR("getaddrinfo failed (%s) - invalid hostname or IP address", gai_strerror(ret));
		return ret;
	}

	if (res->ai_family == PF_INET)
		memcpy(addr, res->ai_addr, sizeof(struct sockaddr_in));
	else if (res->ai_family == PF_INET6)
		memcpy(addr, res->ai_addr, sizeof(struct sockaddr_in6));
	else
		ret = -1;
	
	freeaddrinfo(res);
	return ret;
}

/* CM functions */

/* Handle CM events, stateful with sem */
static int rnet_cma_event_handler(struct rdma_cm_id *cma_id,
				    struct rdma_cm_event *event)
{
	int ret = 0;
	struct rnet_cb *cb = cma_id->context;

	DOCA_LOG_INFO("cma_event type %s cma_id %p (%s)",
		  rdma_event_str(event->event), cma_id,
		  (cma_id == cb->cm_id) ? "parent" : "child");

	switch (event->event) {
	case RDMA_CM_EVENT_ADDR_RESOLVED:
        cb->state = ADDR_RESOLVED;
        DOCA_LOG_INFO("cm event: addr resolved");
		ret = rdma_resolve_route(cma_id, 2000);
		if (ret) {
			DOCA_LOG_ERR("Failed to resolve RDMA route: %d", ret);
			sem_post(&cb->sem);
		}
		break;

	case RDMA_CM_EVENT_ROUTE_RESOLVED:
        cb->state = ROUTE_RESOLVED;
        DOCA_LOG_INFO("cm event: route resolved");
		sem_post(&cb->sem);
		break;

	case RDMA_CM_EVENT_CONNECT_REQUEST:
        cb->state = CONNECT_REQUEST;
		cb->child_cm_id = cma_id;
		DOCA_LOG_INFO("child cma %p", cb->child_cm_id);
		sem_post(&cb->sem);
		break;

	case RDMA_CM_EVENT_CONNECT_RESPONSE:
		DOCA_LOG_INFO("cm event: connect response");
        cb->state = CONNECTED;
		sem_post(&cb->sem);
		break;

	case RDMA_CM_EVENT_ESTABLISHED:
		DOCA_LOG_INFO("cm event: established");

        /*
		 * Server will wake up when first RECV completes.
		 */
		if (!cb->server) {
			cb->state = CONNECTED;
		}
		sem_post(&cb->sem);
		break;

	case RDMA_CM_EVENT_ADDR_ERROR:
	case RDMA_CM_EVENT_ROUTE_ERROR:
	case RDMA_CM_EVENT_CONNECT_ERROR:
	case RDMA_CM_EVENT_UNREACHABLE:
	case RDMA_CM_EVENT_REJECTED:
		DOCA_LOG_ERR("cma event %s, error %d",
			rdma_event_str(event->event), event->status);
		sem_post(&cb->sem);
		ret = -1;
		break;

	case RDMA_CM_EVENT_DISCONNECTED:
		DOCA_LOG_ERR("%s DISCONNECT EVENT...",
			cb->server ? "server" : "client");
		cb->state = DISCONNECTED;
		sem_post(&cb->sem);
		break;

	case RDMA_CM_EVENT_DEVICE_REMOVAL:
		DOCA_LOG_ERR("cma detected device removal!!!!");
		cb->state = ERROR;
		sem_post(&cb->sem);
		ret = -1;
		break;

	default:
		DOCA_LOG_ERR("unhandled event: %s, ignoring",
			rdma_event_str(event->event));
		break;
	}

	return ret;
}

static void *cm_thread(void *arg)
{
	struct rnet_cb *cb = arg;
	struct rdma_cm_event *event;
	int ret;

	while (1) {
		pthread_testcancel();

		ret = rdma_get_cm_event(cb->cm_channel, &event);
		if (ret) {
			DOCA_LOG_ERR("Error getting CM event: %d", ret);
			exit(ret);
		}
		ret = rnet_cma_event_handler(event->id, event);
		rdma_ack_cm_event(event);
		if (ret)
			exit(ret);
	}
}

/* IB initialize functions */

static int rnet_create_qp(struct rnet_cb *cb)
{
	struct ibv_qp_init_attr init_attr;
	struct rdma_cm_id *id;
	int ret;

	memset(&init_attr, 0, sizeof(init_attr));
	init_attr.cap.max_send_wr = RNET_SQ_DEPTH;
	init_attr.cap.max_recv_wr = RNET_RQ_DEPTH;
	init_attr.cap.max_recv_sge = 1;
	init_attr.cap.max_send_sge = 1;
	init_attr.qp_type = IBV_QPT_RC;
	init_attr.send_cq = cb->cq;
	init_attr.recv_cq = cb->cq;
	id = cb->server ? cb->child_cm_id : cb->cm_id;

	if (RNET_SELF_CREATE_QP) {
		cb->qp = ibv_create_qp(cb->pd, &init_attr);
		if (!cb->qp) {
			DOCA_LOG_ERR("Error creating QP using IB");
			return -1;
		}

		struct ibv_qp_attr attr = {
			.qp_state = IBV_QPS_INIT,
			.pkey_index = 0,
			.port_num = id->port_num,
			.qp_access_flags = 0,
		};

		ret = ibv_modify_qp(cb->qp, &attr,
				    IBV_QP_STATE | IBV_QP_PKEY_INDEX |
				    IBV_QP_PORT | IBV_QP_ACCESS_FLAGS);

		if (ret) {
			DOCA_LOG_ERR("Error modifying QP using IB: %d", ret);
			ibv_destroy_qp(cb->qp);
		}
		return ret ? -1 : 0;
	}

	ret = rdma_create_qp(id, cb->pd, &init_attr);
	if (!ret)
		cb->qp = id->qp;
	else
		DOCA_LOG_ERR("Error creating QP using RDMACM: %d", ret);
	return ret;
}

static int rnet_setup_qp(struct rnet_cb *cb, struct rdma_cm_id *cm_id)
{
	int ret;

	cb->pd = ibv_alloc_pd(cm_id->verbs);
	if (!cb->pd) {
		DOCA_LOG_ERR("ibv_alloc_pd failed");
		return errno;
	}
	DOCA_LOG_INFO("Created pd %p", cb->pd);

	cb->channel = ibv_create_comp_channel(cm_id->verbs);
	if (!cb->channel) {
		DOCA_LOG_ERR("ibv_create_comp_channel failed");
		ret = errno;
		goto err1;
	}
	DOCA_LOG_INFO("Created channel %p", cb->channel);

	cb->cq = ibv_create_cq(cm_id->verbs, RNET_SQ_DEPTH * 2, cb,
				cb->channel, 0);
	if (!cb->cq) {
		DOCA_LOG_ERR("ibv_create_cq failed");
		ret = errno;
		goto err2;
	}
	DOCA_LOG_INFO("Created cq %p", cb->cq);

	ret = ibv_req_notify_cq(cb->cq, 0);
	if (ret) {
		DOCA_LOG_ERR("ibv_create_cq failed");
		ret = errno;
		goto err3;
	}

	ret = rnet_create_qp(cb);
	if (ret) {
		goto err3;
	}
	DOCA_LOG_INFO("Created qp %p", cb->qp);
	return 0;

err3:
	ibv_destroy_cq(cb->cq);
err2:
	ibv_destroy_comp_channel(cb->channel);
err1:
	ibv_dealloc_pd(cb->pd);
	return ret;
}

static int rnet_setup_buffers(struct rnet_cb *cb, char *rsend_buf, size_t rsend_buf_size, 
    char *rread_buf, size_t rread_buf_size)
{
	int ret;
	int i, j;

	DOCA_LOG_INFO("Setting up buffers of cb %p", cb);

    /* Setup RECV buffers' MR & WR */

	for(i = 0; i < RNET_NUM_RECV_BUF; i++) {
		cb->recv_buf[i] = (char *)malloc(RNET_MEMBUF_SIZE);
		cb->recv_mr[i] = ibv_reg_mr(cb->pd, cb->recv_buf[i], RNET_MEMBUF_SIZE,
						IBV_ACCESS_LOCAL_WRITE);
		if(!cb->recv_mr[i]) {
			DOCA_LOG_ERR("Register recv_buf reg_mr %d failed", i);
			for(j = 0; j < i; j++) {
				ibv_dereg_mr(cb->recv_mr[j]);
				free(cb->recv_buf[j]);
			}
			return errno;
		}

		cb->recv_sgl[i].addr = (uint64_t)(cb->recv_buf[i]);
		cb->recv_sgl[i].length = RNET_MEMBUF_SIZE;
		cb->recv_sgl[i].lkey = cb->recv_mr[i]->lkey;
		cb->rq_wr[i].sg_list = &(cb->recv_sgl[i]);
		cb->rq_wr[i].num_sge = 1;
	}

	cb->recv_no = 0;

	// cb->recv_buf = (char *)malloc(RNET_MEMBUF_SIZE);
	// cb->recv_mr = ibv_reg_mr(cb->pd, cb->recv_buf, RNET_MEMBUF_SIZE,
	// 			 IBV_ACCESS_LOCAL_WRITE);
	// if (!cb->recv_mr) {
	// 	DOCA_LOG_ERR("Register recv_buf reg_mr failed");
	// 	free(cb->recv_buf);
	// 	return errno;
	// }

	DOCA_LOG_INFO("Registered recv buffers");

	/* Setup SEND buf MR & WR */
	cb->send_buf = (char *)malloc(RNET_MEMBUF_SIZE);
	cb->send_mr = ibv_reg_mr(cb->pd, cb->send_buf, RNET_MEMBUF_SIZE, 0);
	if (!cb->send_mr) {
		DOCA_LOG_ERR("Register send_buf reg_mr failed");
		ret = errno;
		goto err1;
	}

	cb->send_sgl.addr = (uint64_t)cb->send_buf;
	cb->send_sgl.length = RNET_MEMBUF_SIZE;
	cb->send_sgl.lkey = cb->send_mr->lkey;
	cb->sq_wr.opcode = IBV_WR_SEND;
	cb->sq_wr.send_flags = IBV_SEND_SIGNALED;
	cb->sq_wr.sg_list = &cb->send_sgl;
	cb->sq_wr.num_sge = 1;

	DOCA_LOG_INFO("Registered send buffer at %p", cb->send_buf);

    /* Setup READ MRs */
	cb->rsend_mr = ibv_reg_mr(cb->pd, rsend_buf, rsend_buf_size,
				 IBV_ACCESS_LOCAL_WRITE |
				 IBV_ACCESS_REMOTE_READ |
				 IBV_ACCESS_REMOTE_WRITE);
	if (!cb->rsend_mr) {
		DOCA_LOG_ERR("rsend_buf reg_mr failed");
		ret = errno;
		goto err2;
	}

    cb->rread_mr = ibv_reg_mr(cb->pd, rread_buf, rread_buf_size,
				 IBV_ACCESS_LOCAL_WRITE |
				 IBV_ACCESS_REMOTE_READ |
				 IBV_ACCESS_REMOTE_WRITE);
	if (!cb->rread_mr) {
		DOCA_LOG_ERR("rread_buf reg_mr failed");
		ret = errno;
		goto err3;
	}

	/* Setup READ buffer WR template */
	cb->rdma_sq_wr.send_flags = IBV_SEND_SIGNALED;
	cb->rdma_sq_wr.sg_list = &(cb->rdma_sgl);
	cb->rdma_sq_wr.num_sge = 1;

	DOCA_LOG_INFO("Successfully allocated & registered buffers");
	return 0;

err3:
    ibv_dereg_mr(cb->rsend_mr);
err2:
	ibv_dereg_mr(cb->send_mr);
err1:
	for(i = 0; i < RNET_NUM_RECV_BUF; i++) {
		if(cb->recv_mr[i]) {
			ibv_dereg_mr(cb->recv_mr[i]);
		}
		if(cb->recv_buf[i]) {
			free(cb->recv_buf[i]);
		}
	}
	// ibv_dereg_mr(cb->recv_mr);
	// free(cb->recv_buf);
	free(cb->send_buf);
	return ret;
}

static int rnet_self_modify_qp(struct rnet_cb *cb, struct rdma_cm_id *id)
{
	struct ibv_qp_attr qp_attr;
	int qp_attr_mask, ret;

	qp_attr.qp_state = IBV_QPS_INIT;
	ret = rdma_init_qp_attr(id, &qp_attr, &qp_attr_mask);
	if (ret)
		return ret;

	ret = ibv_modify_qp(cb->qp, &qp_attr, qp_attr_mask);
	if (ret)
		return ret;

	qp_attr.qp_state = IBV_QPS_RTR;
	ret = rdma_init_qp_attr(id, &qp_attr, &qp_attr_mask);
	if (ret)
		return ret;

	ret = ibv_modify_qp(cb->qp, &qp_attr, qp_attr_mask);
	if (ret)
		return ret;

	qp_attr.qp_state = IBV_QPS_RTS;
	ret = rdma_init_qp_attr(id, &qp_attr, &qp_attr_mask);
	if (ret)
		return ret;

	return ibv_modify_qp(cb->qp, &qp_attr, qp_attr_mask);
}

static void rnet_init_conn_param(struct rnet_cb *cb,
				  struct rdma_conn_param *conn_param)
{
	memset(conn_param, 0, sizeof(*conn_param));
	conn_param->responder_resources = 1;
	conn_param->initiator_depth = 1;
	conn_param->retry_count = 7;
	conn_param->rnr_retry_count = 7;
	if (RNET_SELF_CREATE_QP)
		conn_param->qp_num = cb->qp->qp_num;
}

int rnet_disconnect(struct rnet_cb *cb, struct rdma_cm_id *id)
{
	struct ibv_qp_attr qp_attr = {};
	int err = 0;

	if (RNET_SELF_CREATE_QP) {
		qp_attr.qp_state = IBV_QPS_ERR;
		err = ibv_modify_qp(cb->qp, &qp_attr, IBV_QP_STATE);
		if (err)
			return err;
	}

	return rdma_disconnect(id);
}

static void rnet_free_buffers(struct rnet_cb *cb)
{
	int i;

	DOCA_LOG_INFO("Unregister and freeing buffers of cb %p", cb);
	for(i = 0; i < RNET_NUM_RECV_BUF; i++) {
		if(cb->recv_mr[i]) {
			ibv_dereg_mr(cb->recv_mr[i]);
		}
		if(cb->recv_buf[i]) {
			free(cb->recv_buf[i]);
		}
	}
	// ibv_dereg_mr(cb->recv_mr);
	ibv_dereg_mr(cb->send_mr);
	ibv_dereg_mr(cb->rsend_mr);
    ibv_dereg_mr(cb->rread_mr);
	// free(cb->recv_buf);
	free(cb->send_buf);
}

static void rnet_free_qp(struct rnet_cb *cb)
{
	ibv_destroy_qp(cb->qp);
	ibv_destroy_cq(cb->cq);
	ibv_destroy_comp_channel(cb->channel);
	ibv_dealloc_pd(cb->pd);
}

/* CQ functions */

static int rnet_cq_event_handler(struct rnet_cb *cb)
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
			DOCA_LOG_INFO("SEND completion");
			sem_post(&(cb->send_sem));
			break;

		case IBV_WC_RDMA_WRITE:
			DOCA_LOG_INFO("WRITE completion");
			break;

		case IBV_WC_RDMA_READ:
			DOCA_LOG_INFO("READ completion");
			cb->rdma_flag = true;
			sem_post(&(cb->rdma_sem));
			break;

		case IBV_WC_RECV:
			DOCA_LOG_INFO("RECV completion");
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

static void *cq_thread(void *arg)
{
	struct rnet_cb *cb = arg;
	struct ibv_cq *ev_cq;
	void *ev_ctx;
	int ret;
	
	DOCA_LOG_INFO("CQ thread started.");

	while (1) {	
		pthread_testcancel();

		ret = ibv_get_cq_event(cb->channel, &ev_cq, &ev_ctx);
		if (ret) {
			DOCA_LOG_ERR("Failed to get cq event!");
			pthread_exit(NULL);
		}
		if (ev_cq != cb->cq) {
			DOCA_LOG_ERR("Unknown CQ!");
			pthread_exit(NULL);
		}
		ret = ibv_req_notify_cq(cb->cq, 0);
		if (ret) {
			DOCA_LOG_ERR("Failed to set notify!");
			pthread_exit(NULL);
		}
		ret = rnet_cq_event_handler(cb);
		ibv_ack_cq_events(cb->cq, 1);
		if (ret)
			pthread_exit(NULL);
	}
}

/* Server functions */

static int rnet_bind_server(struct rnet_cb *cb)
{
	int ret;

	if (cb->sin.ss_family == AF_INET)
		((struct sockaddr_in *) &cb->sin)->sin_port = cb->port;
	else
		((struct sockaddr_in6 *) &cb->sin)->sin6_port = cb->port;

	ret = rdma_bind_addr(cb->cm_id, (struct sockaddr *) &cb->sin);
	if (ret) {
		DOCA_LOG_ERR("Error binding RDMA address: %d", ret);
		return ret;
	}
	DOCA_LOG_INFO("rdma_bind_addr successful");

	DOCA_LOG_INFO("rdma_listen");
	ret = rdma_listen(cb->cm_id, 3);
	if (ret) {
		DOCA_LOG_ERR("Error in rdma_listen: %d", ret);
		return ret;
	}

	return 0;
}

int rnet_server_init(struct rnet_cb *cb, char *rsend_buf, size_t rsend_buf_size,
	char *rread_buf, size_t rread_buf_size)
{
	int ret;

    /* Bind server addr and listen */
	ret = rnet_bind_server(cb);
	if (ret)
		return ret;

    /* Wait for connection request */
	sem_wait(&cb->sem);
	if (cb->state != CONNECT_REQUEST) {
		DOCA_LOG_ERR("Wait for CONNECT_REQUEST state %d",
			cb->state);
		return -1;
	}

    /* Setup QP */
	ret = rnet_setup_qp(cb, cb->child_cm_id);
	if (ret) {
		DOCA_LOG_ERR("setup_qp failed: %d", ret);
		return ret;
	}

	/* Setup buffers and related WR */
	ret = rnet_setup_buffers(cb, rsend_buf, rsend_buf_size, rread_buf, rread_buf_size);
	if (ret) {
		DOCA_LOG_ERR("rnet_setup_buffers failed: %d", ret);
		rnet_free_qp(cb);
		return ret;
	}

	return 0;
}

int rnet_accept(struct rnet_cb *cb)
{
	struct rdma_conn_param conn_param;
	int ret;

	DOCA_LOG_INFO("Accepting client connection request");

	if (RNET_SELF_CREATE_QP) {
		ret = rnet_self_modify_qp(cb, cb->child_cm_id);
		if (ret)
			return ret;

		rnet_init_conn_param(cb, &conn_param);
		ret = rdma_accept(cb->child_cm_id, &conn_param);
	} else {
		ret = rdma_accept(cb->child_cm_id, NULL);
	}
	if (ret) {
		DOCA_LOG_ERR("Error accepting connection request: %d", ret);
		return ret;
	}

	sem_wait(&cb->sem);
	if (cb->state == ERROR) {
		DOCA_LOG_ERR("Wait for CONNECTED state %d", cb->state);
		return -1;
	}
	return 0;
}

int rnet_server_start(struct rnet_cb *cb)
{
	struct ibv_recv_wr *bad_wr;
	int ret;
	int i;

	/* Post RECV to receive requests */

	for(i = 0; i < RNET_NUM_RECV_BUF; i++) {
		ret = ibv_post_recv(cb->qp, &(cb->rq_wr[i]), &bad_wr);
		if (ret) {
			DOCA_LOG_ERR("ibv_post_recv %d failed: %d", i, ret);
			return ret;
		}
	}

	ret = pthread_create(&cb->cqthread, NULL, cq_thread, cb);
	if (ret) {
		DOCA_LOG_ERR("Error creating CQ thread: %d", ret);
		return ret;
	}

	ret = rnet_accept(cb);
	if (ret) {
		DOCA_LOG_ERR("connect error %d", ret);
		return ret;
	}

	return 0;
}

int rnet_server_destroy(struct rnet_cb *cb)
{
	rdma_destroy_id(cb->child_cm_id);
	rnet_free_buffers(cb);
	rnet_free_qp(cb);
}

/* Client functions */

static int rnet_bind_client(struct rnet_cb *cb)
{
	int ret;

	if (cb->sin.ss_family == AF_INET)
		((struct sockaddr_in *) &cb->sin)->sin_port = cb->port;
	else
		((struct sockaddr_in6 *) &cb->sin)->sin6_port = cb->port;

	if (cb->ssource.ss_family) 
		ret = rdma_resolve_addr(cb->cm_id, (struct sockaddr *) &cb->ssource,
					(struct sockaddr *) &cb->sin, 2000);
	else
		ret = rdma_resolve_addr(cb->cm_id, NULL, (struct sockaddr *) &cb->sin, 2000);

	if (ret) {
		DOCA_LOG_ERR("Error resolving addr: %d", ret);
		return ret;
	}

	sem_wait(&cb->sem);
	if (cb->state != ROUTE_RESOLVED) {
		DOCA_LOG_ERR("Waiting for addr/route resolution state %d",
			cb->state);
		return -1;
	}

	DOCA_LOG_INFO("rdma_resolve_addr - rdma_resolve_route successful");
	return 0;
}

int rnet_client_init(struct rnet_cb *cb, char *rsend_buf, size_t rsend_buf_size,
	char *rread_buf, size_t rread_buf_size)
{
	int ret;

	ret = rnet_bind_client(cb);
	if (ret)
		return ret;

	ret = rnet_setup_qp(cb, cb->cm_id);
	if (ret) {
		DOCA_LOG_ERR("setup_qp failed: %d", ret);
		return ret;
	}

	ret = rnet_setup_buffers(cb, rsend_buf, rsend_buf_size, rread_buf, rread_buf_size);
	if (ret) {
		DOCA_LOG_ERR("rnet_setup_buffers failed: %d", ret);
		rnet_free_qp(cb);
		return ret;
	}

	return 0;
}

int rnet_connect_client(struct rnet_cb *cb)
{
	struct rdma_conn_param conn_param;
	int ret;

	rnet_init_conn_param(cb, &conn_param);
	ret = rdma_connect(cb->cm_id, &conn_param);
	if (ret) {
		DOCA_LOG_ERR("Error connecting server: %d", ret);
		return ret;
	}

	sem_wait(&cb->sem);
	if (cb->state != CONNECTED) {
		DOCA_LOG_ERR("Wait for CONNECTED state %d", cb->state);
		return -1;
	}

	if (RNET_SELF_CREATE_QP) {
		ret = rnet_self_modify_qp(cb, cb->cm_id);
		if (ret) {
			DOCA_LOG_ERR("rnet_modify_qp: %d", ret);
			return ret;
		}

		ret = rdma_establish(cb->cm_id);
		if (ret) {
			DOCA_LOG_ERR("rdma_establish: %d", ret);
			return ret;
		}
	}

	DOCA_LOG_INFO("rdma_connect successful");
	return 0;
}

int rnet_client_start(struct rnet_cb *cb)
{
	struct ibv_recv_wr *bad_wr;
	int ret;
	int i;

	for(i = 0; i < RNET_NUM_RECV_BUF; i++) {
		ret = ibv_post_recv(cb->qp, &(cb->rq_wr[i]), &bad_wr);
		if (ret) {
			DOCA_LOG_ERR("ibv_post_recv %d failed: %d", i, ret);
			return ret;
		}
	}

	ret = pthread_create(&cb->cqthread, NULL, cq_thread, cb);
	if (ret) {
		DOCA_LOG_ERR("Error creating CQ thread");
		return ret;
	}

	ret = rnet_connect_client(cb);
	if (ret) {
		DOCA_LOG_ERR("connect error %d", ret);
		return ret;
	}

	return 0;
}

int rnet_client_destroy(struct rnet_cb *cb)
{
	rnet_free_buffers(cb);
	rnet_free_qp(cb);
}

/* Init function 
	This function create CB and CM context, and start CM thread for connection.
*/
int rnet_init(struct rnet_cb **in_cb) {
    int ret = 0;
    struct rnet_cb *cb;
    
    /* Create cb */
    cb =  malloc(sizeof(struct rnet_cb));
    if(!cb) {
        DOCA_LOG_ERR("No memory for cb");
        return -ENOMEM;
    }
    *in_cb = cb;
    memset(cb, 0, sizeof(*cb));
    cb->server = RNET_MODE;
    cb->sin.ss_family = PF_INET;
	cb->port = rte_cpu_to_be_16(7174);
    sem_init(&(cb->sem), 0, 0);
	sem_init(&(cb->recv_sem), 0, 0);
	sem_init(&(cb->rdma_sem), 0, 1);
	sem_init(&(cb->send_sem), 0, 1);
	cb->rdma_flag = false;
	if(!cb->server) {
		ret = get_addr(RNET_SERVER_ADDR, (struct sockaddr *) &cb->sin);
	}
	// ret = get_addr(RNET_CLIENT_ADDR, (struct sockaddr *) &cb->ssource);

    /* Create CM event channel */
    cb->cm_channel = create_event_channel();
    if (!cb->cm_channel) {
		ret = errno;
		goto out;
	}

    /* Use CM to create RDMA id */
    ret = rdma_create_id(cb->cm_channel, &cb->cm_id, cb, RDMA_PS_TCP);
	if (ret) {
		DOCA_LOG_ERR("Error creating RDMA id: %d", ret);
		goto out2;
	}
    DOCA_LOG_INFO("Created cm_id %p", cb->cm_id);

    /* Start CM thread to handle events */
	ret = pthread_create(&cb->cmthread, NULL, cm_thread, cb);
	if (ret) {
		DOCA_LOG_ERR("Error creating CM thread: %d", ret);
		goto out2;
	}

	return 0;

out2:
	rdma_destroy_event_channel(cb->cm_channel);
out:
	sem_destroy(&(cb->sem));
	sem_destroy(&(cb->recv_sem));
	sem_destroy(&(cb->send_sem));
	sem_destroy(&(cb->rdma_sem));
	free(cb);
	*in_cb = NULL;
    return ret;
}

/* Destroy CB and CM context */
int rnet_destroy(struct rnet_cb **cb)
{
	DOCA_LOG_INFO("Destroy cm_id %p", (*cb)->cm_id);
	rdma_destroy_id((*cb)->cm_id);
	rdma_destroy_event_channel((*cb)->cm_channel);
	sem_destroy(&((*cb)->sem));
	sem_destroy(&((*cb)->recv_sem));
	sem_destroy(&((*cb)->send_sem));
	sem_destroy(&((*cb)->rdma_sem));
	free(*cb);
	*cb = NULL;
	return 0;
}