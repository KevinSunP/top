#ifndef __CC_COMMON_H__
#define __CC_COMMON_H__

#include <stdbool.h>
#include <stdint.h>

#include <doca_comch.h>
#include <doca_dev.h>
#include <doca_pe.h>

/* CC Max valid msg size is 4080 B */
#define CC_MAX_MSG_SIZE 4080

/* CC Max valid queue size is 8192 */
#define CC_MAX_QUEUE_SIZE 8192U

/* Timer */
#define SLEEP_IN_NANOS (10 * 1000)

/* Status */
#define STATUS_SUCCESS true	   /* Successful status */
#define STATUS_FAILURE false	   /* Unsuccessful status */

/* Number of send tasks for comch */
#define CC_SEND_TASK_NUM 1024

/* Default server name for client/server matching */
#define CC_DEFAULT_SERVER_NAME "cc_default"

struct cc_msg_status {
	bool is_success;
};

/*
 * CC state - holds either a client or server endpoint.
 * is_server indicates which type was created.
 *
 * The progress engine (pe) is privately owned: callers must never call
 * doca_pe_progress() on it directly; all PE interaction goes through the
 * cc_* wrapper functions.
 */
struct cc_state {
	union {
		struct doca_comch_client *client;
		struct doca_comch_server *server;
	};
	bool is_server;
	const char *server_name;	/* Name used for client to connect */
	struct doca_dev *dev;		/* Device handle for destruction */
	struct doca_dev_rep *dev_rep;	/* Representor device handle for destruction */
	struct doca_pe *pe;		/* Privately owned progress engine */
	uint32_t inflight_sends;	/* Atomic count of pending send requests */
	uint32_t max_inflight;		/* Max in-flight sends (equals send task pool size) */
	void *active_recv;		/* Pointer to currently waiting recv_state */
	void *active_connect;		/* Pointer to currently waiting connect_state */
	doca_error_t conn_error;	/* Set by disconnect callback; checked in cc_recv_msg */
};

typedef struct cc_state cc_state_t;

/* Init client endpoint, open dev with pci addr.
 * server_name == NULL uses CC_DEFAULT_SERVER_NAME.
 * The PE is created internally and owned by cc_state. */
doca_error_t cc_init(cc_state_t *cc_state, struct doca_dev **dev,
		     const char *dev_pci_addr, const char *server_name);

/* Init server endpoint, open dev and dev rep with pci addr.
 * server_name == NULL uses CC_DEFAULT_SERVER_NAME.
 * The PE is created internally and owned by cc_state. */
doca_error_t cc_init_with_rep(cc_state_t *cc_state, struct doca_dev **dev, struct doca_dev_rep **dev_rep,
			      const char *dev_pci_addr, const char *dev_rep_pci_addr,
			      const char *server_name);

/* Server: wait for client connection and receive status */
doca_error_t cc_server_listen(cc_state_t *cc_state, struct doca_comch_connection **peer_conn);

/* Client: connect to server and send status */
doca_error_t cc_client_connect(cc_state_t *cc_state, struct doca_comch_connection **peer_conn);

/* Poll Comch events until either one recv callback fires or the PE queue is drained.
 * Returns DOCA_SUCCESS when a message is received (len updated with msg size).
 * Returns DOCA_ERROR_AGAIN when no message is available after draining the queue.
 * Returns a connection error (e.g. DOCA_ERROR_CONNECTION_ABORTED) if a Comch
 * state change or error was observed and no message was recovered.
 *
 * The PE is privately owned by cc_state; callers must not call doca_pe_progress
 * directly on it. */
doca_error_t cc_recv_msg(cc_state_t *cc_state, void *buffer, size_t *len,
			 struct doca_comch_connection **peer_conn);

/* Submit one async send task.
 * Returns DOCA_SUCCESS on successful submission, DOCA_ERROR_AGAIN when the
 * local task pool is full, or an immediate DOCA error from allocation/submission.
 * The wrapper never retries or buffers submissions. */
doca_error_t cc_send_msg(cc_state_t *cc_state, void *buffer, size_t len,
			 struct doca_comch_connection **peer_conn, union doca_data user_data);

/* Disconnect, destroy endpoint, close dev (and dev rep), destroy internal PE */
void cc_destroy(cc_state_t *cc_state, struct doca_comch_connection *peer);

#endif  // __CC_COMMON_H__
