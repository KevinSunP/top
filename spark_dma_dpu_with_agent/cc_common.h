#ifndef __CC_COMMON_H__
#define __CC_COMMON_H__

#include <stdbool.h>

#include <doca_comm_channel.h>

/* CC Max valid msg size is 4080 B */
#define CC_MAX_MSG_SIZE 4080

/* CC Max valid queue size is 8192 */
#define CC_MAX_QUEUE_SIZE 8192U

/* Timer */
#define SLEEP_IN_NANOS (10 * 1000)

/* Status */
#define STATUS_SUCCESS true	   /* Successful status */
#define STATUS_FAILURE false	   /* Unsuccessful status */

struct cc_msg_status {
	bool is_success;
};

/* Init ep, open dev with pci addr */
doca_error_t cc_init(struct doca_comm_channel_ep_t **ep, struct doca_dev **dev, const char *dev_pci_addr);

/* Init ep, open dev and dev rep with pci addr */
doca_error_t cc_init_with_rep(struct doca_comm_channel_ep_t **ep, struct doca_dev **dev, struct doca_dev_rep **dev_rep,
                const char *dev_pci_addr, const char* dev_rep_pci_addr);

/* Send status */
doca_error_t send_status_msg(struct doca_comm_channel_ep_t *ep, struct doca_comm_channel_addr_t **peer_addr, bool status);

/* Wait for successful status */
doca_error_t wait_for_successful_status_msg(struct doca_comm_channel_ep_t *ep, struct doca_comm_channel_addr_t **peer_addr);

/* Listen and connect to 1 peer */
doca_error_t cc_server_listen(struct doca_comm_channel_ep_t *ep, const char *server_name, struct doca_comm_channel_addr_t **peer_addr);

/* Connect to server */
doca_error_t cc_client_connect(struct doca_comm_channel_ep_t *ep, const char *server_name, struct doca_comm_channel_addr_t **peer_addr);

/* Recv on ep, len bytes at maximum */
doca_error_t cc_recv_msg(struct doca_comm_channel_ep_t *ep, void *buffer, size_t *len, struct doca_comm_channel_addr_t **peer_addr);

/* Send len bytes to peer */
doca_error_t cc_send_msg(struct doca_comm_channel_ep_t *ep, void *buffer, size_t len, struct doca_comm_channel_addr_t **peer_addr);

/* Disconnect with 1 peer, destroy ep, close dev (and dev rep) */
void cc_destroy(struct doca_comm_channel_ep_t *ep, struct doca_comm_channel_addr_t *peer,
	   struct doca_dev *dev, struct doca_dev_rep *dev_rep);

#endif  // __CC_COMMON_H__