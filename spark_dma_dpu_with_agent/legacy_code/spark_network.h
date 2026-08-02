#ifndef __SPARK_NETWORK_H__
#define __SPARK_NETWORK_H__

#include <rte_mbuf.h>
#include <rte_ether.h>
#include <rte_ip.h>

#include "dpdk_common.h"

#define HW_CKSUM

#define DEFAULT_MTU 1500
/* MTU - sizeof(struct rte_ipv4_hdr) - sizeof(struct spark_hdr) */
#define MAX_PAYLOAD_SIZE 1460
/* kv_pair_t is 8 Bytes aligned */
#define MAX_KV_PAYLOAD_SIZE 1460

/* Spark packet types */
#define SPARK_PKT_TYPE_REQUEST 0x1
#define SPARK_PKT_TYPE_RESPONSE 0x2

#define IP_NEXT_PROTO_SPARK 0x88

#define PKT_ALIGN(tot_size, ele_size) (ele_size * (tot_size / ele_size))

/* Communication info */
struct net_info_t {
    struct rte_ether_addr mac_addr;
    uint32_t ip_addr;
};

/* 
    A connection send a region of memory
    that contains data of (mid, rid)
    */
struct conn_info_t {
    struct net_info_t peer_info;
    int mid;
    int rid;
    int msg_id;  // client msg_id for wait msg
    uint32_t seq;
    void *send_addr;
    size_t send_size;
};

struct spark_hdr {
    rte_be32_t mid;
    rte_be32_t rid;
    rte_be32_t msg_id;
    rte_be32_t sent_seq;
    struct {
        uint8_t pkt_type:4;
        uint8_t data_off:4;
    };
    union {
        uint8_t hdr_flags;
        struct {
            uint8_t rsv:7;
            uint8_t fin:1;
        };
    };
    rte_be16_t padding;
} __rte_packed;

/* Generate a request pkt */
void spark_pkt_gen_request(struct rte_mbuf *mbuf, struct net_info_t *local_info, struct net_info_t *peer_info, int msg_id, void *addr, int len);

/* 
    Repeat calling this function to send data
    return 0: some data sent
    return -1: sent fin, i.e. all data sent */
int spark_pkt_gen_response(struct rte_mbuf *mbuf, struct net_info_t *local_info, struct conn_info_t *conn_info);

#endif  // __SPARK_NETWORK_H__