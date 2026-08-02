#include "spark_network.h"

void
spark_pkt_gen_request(struct rte_mbuf *mbuf, struct net_info_t *local_info, struct net_info_t *peer_info, int msg_id, void *addr, int len)
{
    uint32_t seq;
    struct rte_ether_hdr *hdr_ether;
    struct rte_ipv4_hdr *hdr_ip;
    struct spark_hdr *hdr_spark;
    char *payload;
    
    /* Make ethernet header */
    hdr_ether = rte_pktmbuf_mtod(mbuf, struct rte_ether_hdr *);
    hdr_ether->src_addr = local_info->mac_addr;
    hdr_ether->dst_addr = peer_info->mac_addr;
    hdr_ether->ether_type = rte_cpu_to_be_16(RTE_ETHER_TYPE_IPV4);
    mbuf->pkt_len = RTE_ETHER_HDR_LEN;
    mbuf->data_len = RTE_ETHER_HDR_LEN;

    /* Make ip header */
    hdr_ip = (struct rte_ipv4_hdr *)rte_pktmbuf_append(mbuf, sizeof(struct rte_ipv4_hdr));
    hdr_ip->version_ihl = 0x45;  // IPv4, 5 * 4B
    hdr_ip->type_of_service = 0;
    hdr_ip->packet_id = 0;
    hdr_ip->fragment_offset = 0;
    hdr_ip->time_to_live = 0;
    hdr_ip->next_proto_id = IP_NEXT_PROTO_SPARK;
    hdr_ip->hdr_checksum = 0;
    hdr_ip->src_addr = rte_cpu_to_be_32(local_info->ip_addr);
    hdr_ip->dst_addr = rte_cpu_to_be_32(peer_info->ip_addr);

    /* Make spark header */
    hdr_spark = (struct spark_hdr *)rte_pktmbuf_append(mbuf, sizeof(struct spark_hdr));
    hdr_spark->mid = 0;
    hdr_spark->rid = 0;
    hdr_spark->msg_id = rte_cpu_to_be_32((uint32_t)msg_id);
    hdr_spark->sent_seq = 0;
    hdr_spark->pkt_type = SPARK_PKT_TYPE_REQUEST;
    hdr_spark->data_off = sizeof(struct spark_hdr) / 4;
    hdr_spark->hdr_flags = 0;
    hdr_spark->padding = 0;

    /* Fill in payload */
    payload = rte_pktmbuf_append(mbuf, len);
    rte_memcpy(payload, addr, len);
    
    hdr_ip->total_length = rte_cpu_to_be_16(mbuf->data_len - RTE_ETHER_HDR_LEN);

#ifndef HW_CKSUM
    hdr_ip->hdr_checksum = rte_ipv4_cksum(hdr_ip);
#else
    mbuf->l2_len = RTE_ETHER_HDR_LEN;
	mbuf->l3_len = hdr_ip->ihl * 4;
	mbuf->ol_flags |= RTE_MBUF_F_TX_IPV4 | RTE_MBUF_F_TX_IP_CKSUM;
	hdr_ip->hdr_checksum = 0;
#endif
}

int
spark_pkt_gen_response(struct rte_mbuf *mbuf, struct net_info_t *local_info, struct conn_info_t *conn_info)
{
    int ret = 0;
    uint32_t seq;
    struct rte_ether_hdr *hdr_ether;
    struct rte_ipv4_hdr *hdr_ip;
    struct spark_hdr *hdr_spark;
    char *payload;
    size_t payload_len, remain_len;
    
    /* Make ethernet header */
    hdr_ether = rte_pktmbuf_mtod(mbuf, struct rte_ether_hdr *);
    hdr_ether->src_addr = local_info->mac_addr;
    hdr_ether->dst_addr = conn_info->peer_info.mac_addr;
    hdr_ether->ether_type = rte_cpu_to_be_16(RTE_ETHER_TYPE_IPV4);
    mbuf->pkt_len = RTE_ETHER_HDR_LEN;
    mbuf->data_len = RTE_ETHER_HDR_LEN;

    /* Make ip header */
    hdr_ip = (struct rte_ipv4_hdr *)rte_pktmbuf_append(mbuf, sizeof(struct rte_ipv4_hdr));
    hdr_ip->version_ihl = 0x45;  // IPv4, 5 * 4B
    hdr_ip->type_of_service = 0;
    hdr_ip->packet_id = 0;
    hdr_ip->fragment_offset = 0;
    hdr_ip->time_to_live = 0;
    hdr_ip->next_proto_id = IP_NEXT_PROTO_SPARK;
    hdr_ip->hdr_checksum = 0;
    hdr_ip->src_addr = rte_cpu_to_be_32(local_info->ip_addr);
    hdr_ip->dst_addr = rte_cpu_to_be_32(conn_info->peer_info.ip_addr);

    /* Make spark header */
    hdr_spark = (struct spark_hdr *)rte_pktmbuf_append(mbuf, sizeof(struct spark_hdr));
    hdr_spark->mid = conn_info->mid;
    hdr_spark->rid = conn_info->rid;
    hdr_spark->msg_id = conn_info->msg_id;
    hdr_spark->sent_seq = rte_cpu_to_be_32(conn_info->seq);
    hdr_spark->pkt_type = SPARK_PKT_TYPE_RESPONSE;
    hdr_spark->data_off = sizeof(struct spark_hdr) / 4;
    hdr_spark->hdr_flags = 0;
    hdr_spark->padding = 0;

    /* Adjust payload size */
    payload_len = MAX_KV_PAYLOAD_SIZE;
    remain_len = conn_info->send_size - conn_info->seq;
    if(unlikely(remain_len <= payload_len)) {
        seq = conn_info->send_size;
        payload_len = remain_len;
        hdr_spark->fin = 1;
        ret = -1;
    }
    else {
        seq = conn_info->seq + payload_len;
        hdr_spark->hdr_flags = 0;
    }

    /* Fill in payload */
    payload = rte_pktmbuf_append(mbuf, payload_len);
    rte_memcpy(payload, conn_info->send_addr + conn_info->seq, payload_len);
    conn_info->seq = seq;
    
    hdr_ip->total_length = rte_cpu_to_be_16(mbuf->data_len - RTE_ETHER_HDR_LEN);
    
#ifndef HW_CKSUM
    hdr_ip->hdr_checksum = rte_ipv4_cksum(hdr_ip);
#else
    mbuf->l2_len = RTE_ETHER_HDR_LEN;
	mbuf->l3_len = hdr_ip->ihl * 4;
	mbuf->ol_flags |= RTE_MBUF_F_TX_IPV4 | RTE_MBUF_F_TX_IP_CKSUM;
	hdr_ip->hdr_checksum = 0;
#endif
    
    return ret;
}