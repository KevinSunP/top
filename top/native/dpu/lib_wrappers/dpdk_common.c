#include <rte_lcore.h>
#include <rte_malloc.h>

#include <lib_wrappers/dpdk_common.h>

struct rte_eth_conf port_conf = {
    .txmode = {
        .offloads =
            RTE_ETH_TX_OFFLOAD_VLAN_INSERT |
			RTE_ETH_TX_OFFLOAD_IPV4_CKSUM  |
			RTE_ETH_TX_OFFLOAD_UDP_CKSUM   |
			RTE_ETH_TX_OFFLOAD_TCP_CKSUM   |
			RTE_ETH_TX_OFFLOAD_SCTP_CKSUM  |
			RTE_ETH_TX_OFFLOAD_TCP_TSO     |
			RTE_ETH_TX_OFFLOAD_MBUF_FAST_FREE,
    }
};

/**
 * Get the last enabled lcore ID
 *
 * @return
 *   The last enabled lcore ID.
 */
unsigned int
get_last_lcore_id(void)
{
	int i;

	for (i = RTE_MAX_LCORE - 1; i >= 0; i--)
		if (rte_lcore_is_enabled(i))
			return i;
	return 0;
}

/**
 * Get the previous enabled lcore ID
 * @param id
 *  The current lcore ID
 * @return
 *   The previous enabled lcore ID or the current lcore
 *   ID if it is the first available core.
 */
unsigned int
get_previous_lcore_id(unsigned int id)
{
	int i;

	for (i = id - 1; i >= 0; i--)
		if (rte_lcore_is_enabled(i))
			return i;
	return id;
}

static int
assert_link_status(uint16_t port_id)
{
	struct rte_eth_link link;
	uint8_t rep_cnt = MAX_REPEAT_TIMES;
	int link_get_err = -EINVAL;

	memset(&link, 0, sizeof(link));
	do {
		link_get_err = rte_eth_link_get(port_id, &link);
		if (link_get_err == 0 && link.link_status == RTE_ETH_LINK_UP)
			break;
		rte_delay_ms(CHECK_INTERVAL);
	} while (--rep_cnt);

	if (link_get_err < 0) {
		fprintf(stderr, "[ERROR] assert_link_status(): link get is failing: %s\n",
			 rte_strerror(-link_get_err));
		return -1;
	}

	if (link.link_status == RTE_ETH_LINK_DOWN) {
		fprintf(stderr, "[ERROR] assert_link_status(): link is still down\n");
		return -1;
	}

	return 0;
}

int
port_init(int port_id, int nb_rx_queues, int nb_tx_queues, struct rte_mempool *mempool, struct rte_eth_dev_tx_buffer **tx_buffer)
{
    int ret;
    uint16_t i;
	uint16_t nb_rxd = DEFAULT_NB_DESC;
	uint16_t nb_txd = DEFAULT_NB_DESC;
	struct rte_eth_conf local_port_conf = port_conf;
	struct rte_eth_rxconf rxq_conf;
    struct rte_eth_txconf txq_conf;
    struct rte_eth_dev_info dev_info;

    /* get port info */
    ret = rte_eth_dev_info_get(port_id, &dev_info);
    if (ret != 0) {
		fprintf(stderr, "[ERROR] port_init(): error during getting device (port %u) info: %s\n",
			port_id, strerror(-ret));
		return -1;
	}

	local_port_conf.txmode.offloads &= dev_info.tx_offload_capa;

    /* configure port */
	fprintf(stdout, "[INFO] port_init(): initializing port: %d\n", port_id);
	ret = rte_eth_dev_configure(port_id,
		nb_rx_queues, nb_tx_queues, &local_port_conf);
	if (ret < 0) {
		fprintf(stderr, "[ERROR] port_init(): cannot configure device: err=%d, port=%u\n",
			ret, port_id);
		return -1;
	}

	ret = rte_eth_dev_adjust_nb_rx_tx_desc(port_id, &nb_rxd, &nb_txd);
	if (ret < 0) {
		fprintf(stderr, "[ERROR] port_init(): cannot adjust number of descriptors: err=%d, port=%u\n",
				 ret, port_id);
		return -1;
	}

    /* RX and TX queue configuration */
    rxq_conf = dev_info.default_rxconf;
	rxq_conf.offloads = (local_port_conf.rxmode.offloads & dev_info.rx_offload_capa);
    for (i = 0; i < nb_rx_queues; i++) {
		ret = rte_eth_rx_queue_setup(port_id, i, nb_rxd,
				     rte_eth_dev_socket_id(port_id),
				     &rxq_conf,
				     mempool);
		if (ret < 0) {
			fprintf(stderr, "[ERROR] port_init(): Rx queue setup failed: err=%d, port=%u, queue=%u\n",
				ret, port_id, i);
			return -1;
		}
	}

    txq_conf = dev_info.default_txconf;
	txq_conf.offloads = (local_port_conf.txmode.offloads & dev_info.tx_offload_capa);
	for (i = 0; i < nb_tx_queues; i++) {
		ret = rte_eth_tx_queue_setup(port_id, i, nb_txd,
				rte_eth_dev_socket_id(port_id),
				&txq_conf);
		if (ret < 0) {
			fprintf(stderr, "[ERROR] port_init(): Tx queue setup failed: err=%d, port=%u, queue=%u\n",
				ret, port_id, i);
			return -1;
		}
		/* Initialize TX buffers */
		tx_buffer[i] = rte_zmalloc_socket("tx_buffer",
				RTE_ETH_TX_BUFFER_SIZE(MAX_PKT_BURST), 0,
				rte_eth_dev_socket_id(port_id));
		if (tx_buffer[i] == NULL) {
			fprintf(stderr, "[ERROR] port_init(): Cannot allocate buffer for tx: port=%u queue=%u\n",
					port_id, i);
			return -1;
		}

		rte_eth_tx_buffer_init(tx_buffer[i], MAX_PKT_BURST);
	}

	/* set packet types */
	ret = rte_eth_dev_set_ptypes(port_id, RTE_PTYPE_UNKNOWN, NULL,
					     0);
	if (ret < 0) {
		fprintf(stderr, "[ERROR] port_init(): Port %u, Failed to disable Ptype parsing\n", port_id);
		return -1;
	}

    /* set RX port to promiscuous mode */
    ret = rte_eth_promiscuous_enable(port_id);
	if (ret != 0) {
		fprintf(stderr, "[ERROR] port_init(): promiscuous mode enable failed: err=%s, port=%u\n",
			rte_strerror(-ret), port_id);
		return -1;
	}

    /* start port */
    ret = rte_eth_dev_start(port_id);
	if (ret < 0) {
		fprintf(stderr, "[ERROR] port_init(): device start failed: err=%d, port=%u\n",
			ret, port_id);
		return -1;
	}

	ret = assert_link_status(port_id);
	if (ret < 0) {
		fprintf(stderr, "[ERROR] port_init(): link status check failed: err=%d, port=%u\n",
			ret, port_id);
		return -1;
	}

	fprintf(stdout, "[INFO] port_init(): initializing port: %d done\n", port_id);
	return 0;
}

inline void
tx_pkts_flush(uint16_t port_id, uint16_t queue_id, struct rte_mbuf** tx_pkts, uint16_t nb_pkts)
{
    uint16_t nb_tx = rte_eth_tx_burst(port_id, queue_id, tx_pkts, nb_pkts);
    uint16_t sent = 0;
    if (unlikely(nb_tx < nb_pkts)) {
        while (nb_tx < nb_pkts) {
            sent = rte_eth_tx_burst(port_id, queue_id, &(tx_pkts[nb_tx]), nb_pkts - nb_tx);
            nb_tx += sent;
        }
    }
}

inline void
print_meta(struct rte_mbuf* m){
	printf("\nMeta Data\n");
	printf("\t|-Data Offset       : %d\n", m->data_off);
	printf("\t|-Data Len          : %d\n", m->data_len);
	printf("\t|-Data Len          : %d\n", m->pkt_len);
	printf("\t|-L2 Len            : %d\n", m->l2_len);
	printf("\t|-L3 Len            : %d\n", m->l3_len);
}

inline void
print_ether_hdr(struct rte_ether_hdr *eth){
	printf("\nEthernet Header\n");
	printf("\t|-Source Address	: %.2X-%.2X-%.2X-%.2X-%.2X-%.2X\n",eth->src_addr.addr_bytes[0],
		eth->src_addr.addr_bytes[1],eth->src_addr.addr_bytes[2],
		eth->src_addr.addr_bytes[3],eth->src_addr.addr_bytes[4],eth->src_addr.addr_bytes[5]);
	printf("\t|-Destination Address	: %.2X-%.2X-%.2X-%.2X-%.2X-%.2X\n",eth->dst_addr.addr_bytes[0],
		eth->dst_addr.addr_bytes[1],eth->dst_addr.addr_bytes[2],eth->dst_addr.addr_bytes[3],
		eth->dst_addr.addr_bytes[4],eth->dst_addr.addr_bytes[5]);
	printf("\t|-Protocol		: 0x%.4X\n",rte_be_to_cpu_16(eth->ether_type));
}

inline void
print_ipv4_hdr(struct rte_ipv4_hdr *ip){
	char buf[32];  // used for inet_ntop result

	printf("\nIP Header\n");
	printf("\t|-Version           : %d\n", ip->version);
	printf("\t|-Internet Header Length  : %d DWORDS or %d Bytes\n", ip->ihl, (ip->ihl)*4);
	printf("\t|-Type Of Service   : %d\n", ip->type_of_service);
	printf("\t|-Total Length      : %d  Bytes\n", rte_be_to_cpu_16(ip->total_length));
	printf("\t|-Packet ID         : %d\n", rte_be_to_cpu_16(ip->packet_id));
	printf("\t|-Fragment Offset   : %d\n", rte_be_to_cpu_16(ip->fragment_offset));
	printf("\t|-Time To Live      : %d\n", ip->time_to_live);
	printf("\t|-Next Protocol     : %d\n", ip->next_proto_id);
	printf("\t|-Header Checksum   : %d\n", rte_be_to_cpu_16(ip->hdr_checksum));
	printf("\t|-Source IP         : %s\n", inet_ntop(AF_INET, &ip->src_addr, buf, 32));
	printf("\t|-Destination IP    : %s\n", inet_ntop(AF_INET, &ip->dst_addr, buf, 32));
	if(ip->ihl > 5){
		printf("\t|-Option            : %d\n", rte_be_to_cpu_32(*(uint32_t*)(ip+1)));
	}
}

inline void
print_tcp_hdr(struct rte_tcp_hdr *tcp){
	printf("\nTCP Header\n");
   	printf("\t|-Source Port          : %u\n", rte_be_to_cpu_16(tcp->src_port));
   	printf("\t|-Destination Port     : %u\n", rte_be_to_cpu_16(tcp->dst_port));
   	printf("\t|-Sequence Number      : %u\n", rte_be_to_cpu_32(tcp->sent_seq));
   	printf("\t|-Acknowledge Number   : %u\n", rte_be_to_cpu_32(tcp->recv_ack));
   	printf("\t|-Header Length        : %d DWORDS or %d BYTES\n", tcp->data_off, tcp->data_off*4);
	printf("\t|----------Flags-----------\n");
	printf("\t\t|-Urgent Flag          : %d\n", tcp->urg);
	printf("\t\t|-Acknowledgement Flag : %d\n", tcp->ack);
	printf("\t\t|-Push Flag            : %d\n", tcp->psh);
	printf("\t\t|-Reset Flag           : %d\n", tcp->rst);
	printf("\t\t|-Synchronise Flag     : %d\n", tcp->syn);
	printf("\t\t|-Finish Flag          : %d\n", tcp->fin);
	printf("\t|-Window size          : %d\n", rte_be_to_cpu_16(tcp->rx_win));
	printf("\t|-Checksum             : %d\n", rte_be_to_cpu_16(tcp->cksum));
	printf("\t|-Urgent Pointer       : %d\n", tcp->tcp_urp);
}

inline void
print_udp_hdr(struct rte_udp_hdr *udp){
	printf("\nUDP Header\n");
	printf("\t|-Source Port    	    : %d\n", rte_be_to_cpu_16(udp->src_port));
	printf("\t|-Destination Port	: %d\n", rte_be_to_cpu_16(udp->dst_port));
	printf("\t|-UDP Length      	: %d\n", rte_be_to_cpu_16(udp->dgram_len));
	printf("\t|-UDP Checksum   	    : %d\n", rte_be_to_cpu_16(udp->dgram_cksum));
}
