#include <stdlib.h>
#include <string.h>
#include <time.h>

#include <doca_comch.h>
#include <doca_ctx.h>
#include <doca_dev.h>
#include <doca_error.h>
#include <doca_log.h>
#include <doca_pe.h>

#include <lib_wrappers/cc_common.h>
#include <lib_wrappers/doca_common.h>

DOCA_LOG_REGISTER(CC_COMMON);

/*
 * Temporary state used while a caller is actively polling for one receive.
 * There is intentionally no wrapper-owned receive buffering between calls.
 */
struct cc_recv_state {
	doca_error_t result;
	bool done;
	uint8_t *buffer;
	uint32_t msg_len;
	uint32_t buf_size;
};

struct cc_connect_state {
	doca_error_t result;
	bool done;
	struct doca_comch_connection *connection;
};

/*
 * Helper: allocate and submit a comch send task.
 * Returns DOCA_SUCCESS on success, error code on failure.
 */
static doca_error_t
comch_send_alloc_submit(cc_state_t *cc_state,
			struct doca_comch_connection *peer_conn,
			void *buffer, uint32_t len,
			union doca_data task_user_data)
{
	doca_error_t result;
	struct doca_comch_task_send *task;

	if (!cc_state->is_server) {
		result = doca_comch_client_task_send_alloc_init(cc_state->client, peer_conn,
								buffer, len, &task);
	} else {
		result = doca_comch_server_task_send_alloc_init(cc_state->server, peer_conn,
								buffer, len, &task);
	}
	if (result != DOCA_SUCCESS)
		return result;

	doca_task_set_user_data(doca_comch_task_send_as_task(task), task_user_data);

	result = doca_task_submit(doca_comch_task_send_as_task(task));
	if (result != DOCA_SUCCESS)
		doca_task_free(doca_comch_task_send_as_task(task));

	return result;
}

/*
 * Send task completion callback (success path)
 */
static void send_task_completion_callback(struct doca_comch_task_send *task,
					  union doca_data task_user_data,
					  union doca_data ctx_user_data)
{
	cc_state_t *cc_state = (cc_state_t *)ctx_user_data.ptr;
	(void)task_user_data;

	if (cc_state != NULL)
		__atomic_fetch_sub(&cc_state->inflight_sends, 1, __ATOMIC_SEQ_CST);
	doca_task_free(doca_comch_task_send_as_task(task));
}

/*
 * Send task error callback.
 */
static void send_task_completion_err_callback(struct doca_comch_task_send *task,
					      union doca_data task_user_data,
					      union doca_data ctx_user_data)
{
	struct doca_task *task_base = doca_comch_task_send_as_task(task);
	cc_state_t *cc_state = (cc_state_t *)ctx_user_data.ptr;
	(void)task_user_data;

	DOCA_LOG_ERR("Comch send task failed: %s", doca_error_get_descr(doca_task_get_status(task_base)));
	if (cc_state != NULL)
		__atomic_fetch_sub(&cc_state->inflight_sends, 1, __ATOMIC_SEQ_CST);
	doca_task_free(task_base);
}

/*
 * Receive message callback — only fires on success.
 */
static void message_recv_callback(struct doca_comch_event_msg_recv *event,
				  uint8_t *recv_buffer,
				  uint32_t msg_len,
				  struct doca_comch_connection *comch_connection)
{
	cc_state_t *cc_state;
	struct cc_recv_state *recv_state;
	(void)event;

	cc_state = (cc_state_t *)doca_comch_connection_get_user_data(comch_connection).ptr;
	if (cc_state == NULL)
		return;

	recv_state = (struct cc_recv_state *)cc_state->active_recv;
	if (recv_state == NULL) {
		DOCA_LOG_DBG("Dropping unexpected Comch message (%u bytes) with no active recv poll", msg_len);
		return;
	}

	/* The recv callback is only invoked when a message arrives, so it cannot
	 * "fail" in the traditional sense. However, if copy_len < msg_len due to
	 * buffer too small, we still report success with truncated data. */
	uint32_t copy_len = (msg_len < recv_state->buf_size) ? msg_len : recv_state->buf_size;
	if (recv_state->buffer != NULL && copy_len > 0)
		memcpy(recv_state->buffer, recv_buffer, copy_len);
	recv_state->msg_len = msg_len;
	recv_state->result = DOCA_SUCCESS;
	recv_state->done = true;
}

/*
 * Server connection event callback
 */
static void server_connection_event_callback(struct doca_comch_event_connection_status_changed *event,
						     struct doca_comch_connection *comch_connection,
						     uint8_t change_successful)
{
	cc_state_t *cc_state;
	struct cc_connect_state *conn_state;
	union doca_data user_data;
	doca_error_t result;
	(void)event;

	if (!change_successful) {
		DOCA_LOG_ERR("Failed connection received");
		return;
	}

	result = doca_ctx_get_user_data(doca_comch_server_as_ctx(
		doca_comch_server_get_server_ctx(comch_connection)), &user_data);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to get server ctx user data: %s", doca_error_get_descr(result));
		return;
	}
	cc_state = (cc_state_t *)user_data.ptr;

	if (cc_state == NULL)
		return;

	conn_state = (struct cc_connect_state *)cc_state->active_connect;
	if (conn_state != NULL) {
		conn_state->connection = comch_connection;
		conn_state->result = DOCA_SUCCESS;
		conn_state->done = true;
	}
}

/*
 * Server disconnection event callback.
 * Signals cc_recv_msg that the connection is gone so it can return an error
 * rather than spinning until the PE queue drains.
 */
static void
server_disconnection_event_callback(struct doca_comch_event_connection_status_changed *event,
					    struct doca_comch_connection *comch_connection,
					    uint8_t change_successful)
{
	cc_state_t *cc_state;
	(void)event;
	(void)change_successful;

	cc_state = (cc_state_t *)doca_comch_connection_get_user_data(comch_connection).ptr;
	if (cc_state != NULL && cc_state->conn_error == DOCA_SUCCESS)
		cc_state->conn_error = DOCA_ERROR_CONNECTION_ABORTED;
}

/*
 * Configure send tasks for client
 */
static doca_error_t
configure_send_tasks_client(cc_state_t *cc_state)
{
	doca_error_t result;

	result = doca_comch_client_task_send_set_conf(cc_state->client,
						      send_task_completion_callback,
						      send_task_completion_err_callback,
						      CC_SEND_TASK_NUM);
	if (result != DOCA_SUCCESS)
		DOCA_LOG_ERR("Failed setting send task cbs for client: %s", doca_error_get_descr(result));

	return result;
}

/*
 * Configure send tasks for server
 */
static doca_error_t
configure_send_tasks_server(cc_state_t *cc_state)
{
	doca_error_t result;

	result = doca_comch_server_task_send_set_conf(cc_state->server,
						      send_task_completion_callback,
						      send_task_completion_err_callback,
						      CC_SEND_TASK_NUM);
	if (result != DOCA_SUCCESS)
		DOCA_LOG_ERR("Failed setting send task cbs for server: %s", doca_error_get_descr(result));

	return result;
}

/*
 * Helper: stop context and wait for it to reach idle state
 */
static void
stop_ctx_and_wait(struct doca_ctx *ctx, struct doca_pe *pe)
{
	enum doca_ctx_states state;

	(void)doca_ctx_stop(ctx);

	if (pe != NULL) {
		do {
			(void)doca_pe_progress(pe);
			(void)doca_ctx_get_state(ctx, &state);
		} while (state != DOCA_CTX_STATE_IDLE);
	}
}

doca_error_t
cc_init(cc_state_t *cc_state, struct doca_dev **dev, const char *dev_pci_addr,
	const char *server_name)
{
	doca_error_t result;
	uint32_t max_msg_size, max_queue_size;
	struct doca_devinfo *devinfo;
	const char *effective_server_name = (server_name != NULL) ? server_name : CC_DEFAULT_SERVER_NAME;

	memset(cc_state, 0, sizeof(*cc_state));
	cc_state->conn_error = DOCA_SUCCESS;

	/* Open dev */
	result = open_doca_device_with_pci(dev_pci_addr, NULL, dev);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to open DOCA device based on PCI address");
		return result;
	}

	devinfo = doca_dev_as_devinfo(*dev);

	/* Get max capabilities */
	result = doca_comch_cap_get_max_msg_size(devinfo, &max_msg_size);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to get max message size: %s", doca_error_get_descr(result));
		doca_dev_close(*dev);
		return result;
	}

	result = doca_comch_cap_get_max_recv_queue_size(devinfo, &max_queue_size);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to get max recv queue size: %s", doca_error_get_descr(result));
		doca_dev_close(*dev);
		return result;
	}

	/* Create PE — privately owned by cc_state */
	result = doca_pe_create(&cc_state->pe);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to create PE: %s", doca_error_get_descr(result));
		doca_dev_close(*dev);
		return result;
	}

	/* Create client endpoint */
	result = doca_comch_client_create(*dev, effective_server_name, &cc_state->client);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to create Comm Channel client: %s", doca_error_get_descr(result));
		doca_pe_destroy(cc_state->pe);
		doca_dev_close(*dev);
		return result;
	}
	cc_state->is_server = false;
	cc_state->server_name = effective_server_name;
	cc_state->dev = *dev;
	cc_state->max_inflight = CC_SEND_TASK_NUM;
	cc_state->inflight_sends = 0;

	result = doca_pe_connect_ctx(cc_state->pe, doca_comch_client_as_ctx(cc_state->client));
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to connect PE to Comm Channel client context: %s",
			     doca_error_get_descr(result));
		doca_comch_client_destroy(cc_state->client);
		doca_pe_destroy(cc_state->pe);
		doca_dev_close(*dev);
		return result;
	}

	/* Set client properties */
	result = doca_comch_client_set_max_msg_size(cc_state->client,
						    (max_msg_size < CC_MAX_MSG_SIZE) ? max_msg_size : CC_MAX_MSG_SIZE);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to set max_msg_size property: %s", doca_error_get_descr(result));
		doca_comch_client_destroy(cc_state->client);
		doca_pe_destroy(cc_state->pe);
		doca_dev_close(*dev);
		return result;
	}

	result = doca_comch_client_set_recv_queue_size(cc_state->client,
						       (max_queue_size < CC_MAX_QUEUE_SIZE) ? max_queue_size : CC_MAX_QUEUE_SIZE);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to set recv_queue_size property: %s", doca_error_get_descr(result));
		doca_comch_client_destroy(cc_state->client);
		doca_pe_destroy(cc_state->pe);
		doca_dev_close(*dev);
		return result;
	}

	result = configure_send_tasks_client(cc_state);
	if (result != DOCA_SUCCESS) {
		doca_comch_client_destroy(cc_state->client);
		doca_pe_destroy(cc_state->pe);
		doca_dev_close(*dev);
		return result;
	}

	result = doca_ctx_set_user_data(doca_comch_client_as_ctx(cc_state->client),
					(union doca_data){.ptr = cc_state});
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to set client ctx user data: %s", doca_error_get_descr(result));
		doca_comch_client_destroy(cc_state->client);
		doca_pe_destroy(cc_state->pe);
		doca_dev_close(*dev);
		return result;
	}

	return DOCA_SUCCESS;
}

doca_error_t
cc_init_with_rep(cc_state_t *cc_state, struct doca_dev **dev, struct doca_dev_rep **dev_rep,
		 const char *dev_pci_addr, const char *dev_rep_pci_addr,
		 const char *server_name)
{
	doca_error_t result;
	uint32_t max_msg_size, max_queue_size;
	struct doca_devinfo *devinfo;
	const char *effective_server_name = (server_name != NULL) ? server_name : CC_DEFAULT_SERVER_NAME;

	memset(cc_state, 0, sizeof(*cc_state));
	cc_state->conn_error = DOCA_SUCCESS;

	/* Open dev */
	result = open_doca_device_with_pci(dev_pci_addr, NULL, dev);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to open DOCA device based on PCI address");
		return result;
	}

	devinfo = doca_dev_as_devinfo(*dev);

	/* Open dev rep */
	result = open_doca_device_rep_with_pci(*dev, DOCA_DEVINFO_REP_FILTER_NET, dev_rep_pci_addr, dev_rep);
	if (result != DOCA_SUCCESS) {
		/* Some DPU setups expose host-PF representors only through the
		 * broader ALL filter even though they are valid Comch server reps. */
		result = open_doca_device_rep_with_pci(*dev, DOCA_DEVINFO_REP_FILTER_ALL, dev_rep_pci_addr, dev_rep);
	}
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to open DOCA device representor based on PCI address");
		doca_dev_close(*dev);
		return result;
	}

	/* Get max capabilities */
	result = doca_comch_cap_get_max_msg_size(devinfo, &max_msg_size);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to get max message size: %s", doca_error_get_descr(result));
		doca_dev_rep_close(*dev_rep);
		doca_dev_close(*dev);
		return result;
	}

	result = doca_comch_cap_get_max_recv_queue_size(devinfo, &max_queue_size);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to get max recv queue size: %s", doca_error_get_descr(result));
		doca_dev_rep_close(*dev_rep);
		doca_dev_close(*dev);
		return result;
	}

	/* Create PE — privately owned by cc_state */
	result = doca_pe_create(&cc_state->pe);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to create PE: %s", doca_error_get_descr(result));
		doca_dev_rep_close(*dev_rep);
		doca_dev_close(*dev);
		return result;
	}

	/* Create server endpoint */
	result = doca_comch_server_create(*dev, *dev_rep, effective_server_name, &cc_state->server);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to create Comm Channel server: %s", doca_error_get_descr(result));
		doca_pe_destroy(cc_state->pe);
		doca_dev_rep_close(*dev_rep);
		doca_dev_close(*dev);
		return result;
	}
	cc_state->is_server = true;
	cc_state->server_name = effective_server_name;
	cc_state->dev = *dev;
	cc_state->dev_rep = *dev_rep;
	cc_state->max_inflight = CC_SEND_TASK_NUM;
	cc_state->inflight_sends = 0;

	result = doca_pe_connect_ctx(cc_state->pe, doca_comch_server_as_ctx(cc_state->server));
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to connect PE to Comm Channel server context: %s",
			     doca_error_get_descr(result));
		doca_comch_server_destroy(cc_state->server);
		doca_pe_destroy(cc_state->pe);
		doca_dev_rep_close(*dev_rep);
		doca_dev_close(*dev);
		return result;
	}

	/* Set server properties */
	result = doca_comch_server_set_max_msg_size(cc_state->server,
						    (max_msg_size < CC_MAX_MSG_SIZE) ? max_msg_size : CC_MAX_MSG_SIZE);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to set max_msg_size property: %s", doca_error_get_descr(result));
		doca_comch_server_destroy(cc_state->server);
		doca_pe_destroy(cc_state->pe);
		doca_dev_rep_close(*dev_rep);
		doca_dev_close(*dev);
		return result;
	}

	result = doca_comch_server_set_recv_queue_size(cc_state->server,
						       (max_queue_size < CC_MAX_QUEUE_SIZE) ? max_queue_size : CC_MAX_QUEUE_SIZE);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to set recv_queue_size property: %s", doca_error_get_descr(result));
		doca_comch_server_destroy(cc_state->server);
		doca_pe_destroy(cc_state->pe);
		doca_dev_rep_close(*dev_rep);
		doca_dev_close(*dev);
		return result;
	}

	result = configure_send_tasks_server(cc_state);
	if (result != DOCA_SUCCESS) {
		doca_comch_server_destroy(cc_state->server);
		doca_pe_destroy(cc_state->pe);
		doca_dev_rep_close(*dev_rep);
		doca_dev_close(*dev);
		return result;
	}

	result = doca_ctx_set_user_data(doca_comch_server_as_ctx(cc_state->server),
					(union doca_data){.ptr = cc_state});
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to set server ctx user data: %s", doca_error_get_descr(result));
		doca_comch_server_destroy(cc_state->server);
		doca_pe_destroy(cc_state->pe);
		doca_dev_rep_close(*dev_rep);
		doca_dev_close(*dev);
		return result;
	}

	return DOCA_SUCCESS;
}

doca_error_t
cc_server_listen(cc_state_t *cc_state, struct doca_comch_connection **peer_conn)
{
	doca_error_t result;
	struct timespec ts = {
		.tv_nsec = SLEEP_IN_NANOS,
	};
	struct cc_connect_state conn_state = {0};
	struct cc_recv_state recv_state = {0};
	struct cc_msg_status status_msg;
	struct doca_ctx *ctx;

	if (!cc_state->is_server) {
		DOCA_LOG_ERR("Endpoint is not a server");
		return DOCA_ERROR_INVALID_VALUE;
	}

	ctx = doca_comch_server_as_ctx(cc_state->server);

	/* Register receive callback */
	result = doca_comch_server_event_msg_recv_register(cc_state->server, message_recv_callback);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to register recv callback: %s", doca_error_get_descr(result));
		return result;
	}

	/* Register connection event callback */
	result = doca_comch_server_event_connection_status_changed_register(cc_state->server,
									    server_connection_event_callback,
									    server_disconnection_event_callback);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to register connection callback: %s", doca_error_get_descr(result));
		return result;
	}

	/* Set up connection state for tracking */
	conn_state.done = false;
	conn_state.result = DOCA_ERROR_TIME_OUT;
	cc_state->active_connect = &conn_state;

	/* Start server context */
	result = doca_ctx_start(ctx);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to start server context: %s", doca_error_get_descr(result));
		return result;
	}

	DOCA_LOG_INFO("Waiting for client to establish connection");

	/* Progress PE until connection is established */
	while (!conn_state.done) {
		if (doca_pe_progress(cc_state->pe) == 0)
			nanosleep(&ts, &ts);
	}

	if (conn_state.result != DOCA_SUCCESS) {
		cc_state->active_connect = NULL;
		DOCA_LOG_ERR("Client failed to connect: %s", doca_error_get_descr(conn_state.result));
		return conn_state.result;
	}

	*peer_conn = conn_state.connection;
	cc_state->active_connect = NULL;
	DOCA_LOG_INFO("Client connected, waiting for status message");

	union doca_data conn_user_data;
	conn_user_data.ptr = cc_state;
	result = doca_comch_connection_set_user_data(*peer_conn, conn_user_data);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to set connection user data: %s", doca_error_get_descr(result));
		return result;
	}

	/* Now wait for status message */
	recv_state.done = false;
	recv_state.result = DOCA_ERROR_TIME_OUT;
	recv_state.buffer = (uint8_t *)&status_msg;
	recv_state.buf_size = sizeof(struct cc_msg_status);
	recv_state.msg_len = 0;
	cc_state->active_recv = &recv_state;

	/* Progress PE until message is received */
	while (!recv_state.done) {
		if (doca_pe_progress(cc_state->pe) == 0)
			nanosleep(&ts, &ts);
	}
	cc_state->active_recv = NULL;

	if (recv_state.result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Status message was not received: %s", doca_error_get_descr(recv_state.result));
		return recv_state.result;
	}

	if (!status_msg.is_success) {
		DOCA_LOG_ERR("Failure status received");
		return DOCA_ERROR_INVALID_VALUE;
	}

	DOCA_LOG_INFO("Peer verified connection");
	return DOCA_SUCCESS;
}

doca_error_t
cc_client_connect(cc_state_t *cc_state, struct doca_comch_connection **peer_conn)
{
	doca_error_t result;
	struct timespec ts = {
		.tv_nsec = SLEEP_IN_NANOS,
	};
	struct doca_ctx *ctx;
	struct cc_msg_status status_msg;
	enum doca_ctx_states state;

	if (cc_state->is_server) {
		DOCA_LOG_ERR("Endpoint is not a client");
		return DOCA_ERROR_INVALID_VALUE;
	}

	ctx = doca_comch_client_as_ctx(cc_state->client);

	/* Register receive callback */
	result = doca_comch_client_event_msg_recv_register(cc_state->client, message_recv_callback);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to register recv callback: %s", doca_error_get_descr(result));
		return result;
	}

	/* Start client context - triggers connection */
	result = doca_ctx_start(ctx);
	if (result != DOCA_ERROR_IN_PROGRESS && result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to start client context: %s", doca_error_get_descr(result));
		return result;
	}

	DOCA_LOG_INFO("Waiting for connection to server");

	/* Progress PE until context reaches RUNNING state */
	do {
		if (doca_pe_progress(cc_state->pe) == 0)
			nanosleep(&ts, &ts);
		result = doca_ctx_get_state(ctx, &state);
		if (result != DOCA_SUCCESS) {
			DOCA_LOG_ERR("Failed to get context state: %s", doca_error_get_descr(result));
			return result;
		}
	} while (state != DOCA_CTX_STATE_RUNNING);

	/* Get the connection */
	result = doca_comch_client_get_connection(cc_state->client, peer_conn);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to get connection: %s", doca_error_get_descr(result));
		return result;
	}

	union doca_data conn_user_data;
	conn_user_data.ptr = cc_state;
	result = doca_comch_connection_set_user_data(*peer_conn, conn_user_data);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to set connection user data: %s", doca_error_get_descr(result));
		return result;
	}

	DOCA_LOG_INFO("Connection to server established, sending status message");

	status_msg.is_success = true;
	result = cc_send_msg(cc_state, &status_msg, sizeof(status_msg), peer_conn,
			     (union doca_data){.u64 = 0});
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to submit status message: %s", doca_error_get_descr(result));
		return result;
	}

	/* Progress PE until send completes */
	while (__atomic_load_n(&cc_state->inflight_sends, __ATOMIC_SEQ_CST) != 0) {
		if (doca_pe_progress(cc_state->pe) == 0)
			nanosleep(&ts, &ts);
	}

	DOCA_LOG_INFO("Connection to server was established successfully");
	return DOCA_SUCCESS;
}

doca_error_t
cc_recv_msg(cc_state_t *cc_state, void *buffer, size_t *len,
	    struct doca_comch_connection **peer_conn)
{
	struct cc_recv_state recv_state = {0};
	int progress_ret;

	(void)peer_conn;

	if (*len > 0 && *len < UINT32_MAX)
		recv_state.buf_size = (uint32_t)*len;
	else
		recv_state.buf_size = CC_MAX_MSG_SIZE;

	recv_state.buffer = (uint8_t *)buffer;
	recv_state.done = false;
	recv_state.result = DOCA_ERROR_TIME_OUT;
	cc_state->active_recv = &recv_state;

	do {
		progress_ret = doca_pe_progress(cc_state->pe);
	} while (!recv_state.done && progress_ret > 0 &&
		 cc_state->conn_error == DOCA_SUCCESS);
	cc_state->active_recv = NULL;

	if (!recv_state.done) {
		/* Return connection error if no message arrived and connection dropped */
		if (cc_state->conn_error != DOCA_SUCCESS)
			return cc_state->conn_error;
		return DOCA_ERROR_AGAIN;
	}

	if (recv_state.result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Receive message failed: %s",
			     doca_error_get_descr(recv_state.result));
		return recv_state.result;
	}

	*len = recv_state.msg_len;
	return DOCA_SUCCESS;
}

doca_error_t
cc_send_msg(cc_state_t *cc_state, void *buffer, size_t len,
	    struct doca_comch_connection **peer_conn, union doca_data user_data)
{
	doca_error_t result;

	/* Check in-flight capacity */
	if (__atomic_load_n(&cc_state->inflight_sends, __ATOMIC_SEQ_CST) >= cc_state->max_inflight)
		return DOCA_ERROR_AGAIN;

	result = comch_send_alloc_submit(cc_state, *peer_conn, buffer, (uint32_t)len, user_data);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to allocate send task: %s", doca_error_get_descr(result));
		return result;
	}

	__atomic_fetch_add(&cc_state->inflight_sends, 1, __ATOMIC_SEQ_CST);
	return DOCA_SUCCESS;
}

void
cc_destroy(cc_state_t *cc_state, struct doca_comch_connection *peer)
{
	doca_error_t result;
	struct doca_ctx *ctx;

	if (cc_state->is_server) {
		/* Disconnect peer if needed */
		if (peer != NULL && cc_state->server != NULL) {
			result = doca_comch_server_disconnect(cc_state->server, peer);
			if (result != DOCA_SUCCESS)
				DOCA_LOG_DBG("Failed to disconnect from peer: %s", doca_error_get_descr(result));
		}

		/* Stop and destroy server */
		if (cc_state->server != NULL) {
			ctx = doca_comch_server_as_ctx(cc_state->server);
			stop_ctx_and_wait(ctx, cc_state->pe);

			result = doca_comch_server_destroy(cc_state->server);
			if (result != DOCA_SUCCESS)
				DOCA_LOG_ERR("Failed to destroy server: %s", doca_error_get_descr(result));
		}
	} else {
		/* Stop and destroy client */
		if (cc_state->client != NULL) {
			ctx = doca_comch_client_as_ctx(cc_state->client);
			stop_ctx_and_wait(ctx, cc_state->pe);

			result = doca_comch_client_destroy(cc_state->client);
			if (result != DOCA_SUCCESS)
				DOCA_LOG_ERR("Failed to destroy client: %s", doca_error_get_descr(result));
		}
	}

	if (cc_state->dev_rep != NULL) {
		result = doca_dev_rep_close(cc_state->dev_rep);
		if (result != DOCA_SUCCESS)
			DOCA_LOG_ERR("Failed to close DOCA device representor: %s", doca_error_get_descr(result));
	}

	if (cc_state->dev != NULL) {
		result = doca_dev_close(cc_state->dev);
		if (result != DOCA_SUCCESS)
			DOCA_LOG_ERR("Failed to close DOCA device: %s", doca_error_get_descr(result));
	}

	if (cc_state->pe != NULL) {
		result = doca_pe_destroy(cc_state->pe);
		if (result != DOCA_SUCCESS)
			DOCA_LOG_ERR("Failed to destroy PE: %s", doca_error_get_descr(result));
		cc_state->pe = NULL;
	}
}
