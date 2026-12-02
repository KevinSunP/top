#ifndef __DPDK_COMMON_H__
#define __DPDK_COMMON_H__

#include <rte_common.h>
#include <rte_ethdev.h>
#include <rte_mempool.h>
#include <rte_ether.h>
#include <rte_ip.h>
#include <rte_tcp.h>
#include <rte_udp.h>

#define DEFAULT_NB_DESC 1024
#define MAX_PKT_BURST 32

/* Check link status params */
#define CHECK_INTERVAL 1000  /* 100ms */
#define MAX_REPEAT_TIMES 90  /* 9s (90 * 100ms) in total */

unsigned int get_last_lcore_id(void);

unsigned int get_previous_lcore_id(unsigned int id);

/* Initialize 1 port */
int port_init(int port_id, int nb_rx_queues, int nb_tx_queues, struct rte_mempool *mempool, struct rte_eth_dev_tx_buffer **tx_buffer);

/* Flush the buffer, make sure to flush nb_pkts, otherwise wait */
void tx_pkts_flush(uint16_t port_id, uint16_t queue_id, struct rte_mbuf** tx_pkts, uint16_t nb_pkts);

/* Print mbuf */

void print_meta(struct rte_mbuf* m);

void print_ether_hdr(struct rte_ether_hdr *eth);

void print_ipv4_hdr(struct rte_ipv4_hdr *ip);

void print_tcp_hdr(struct rte_tcp_hdr *tcp);

void print_udp_hdr(struct rte_udp_hdr *udp);

#endif  // __DPDK_COMMON_H__
