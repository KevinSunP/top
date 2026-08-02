/*
 * dump_gid.c — dump the GID table for a given RDMA device/port
 *
 * Usage: ./dump_gid [device_name] [port_num]
 *
 * Compile: gcc -o dump_gid dump_gid.c -libverbs
 *
 * This helps identify which GID index to use for RNET_GID_INDEX.
 * Look for a non-zero, non-link-local (not starting with fe80) GID.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <infiniband/verbs.h>

int main(int argc, char *argv[])
{
    const char *dev_name = NULL;
    uint8_t port_num = 1;
    struct ibv_device **dev_list;
    struct ibv_device *dev = NULL;
    struct ibv_context *ctx;
    int num_devices = 0;

    if (argc > 1) dev_name = argv[1];
    if (argc > 2) port_num = (uint8_t)atoi(argv[2]);

    dev_list = ibv_get_device_list(&num_devices);
    if (!dev_list || num_devices == 0) {
        fprintf(stderr, "No RDMA devices found\n");
        return 1;
    }

    if (dev_name) {
        for (int i = 0; i < num_devices; i++) {
            if (strcmp(ibv_get_device_name(dev_list[i]), dev_name) == 0) {
                dev = dev_list[i];
                break;
            }
        }
    } else {
        dev = dev_list[0];
    }

    if (!dev) {
        fprintf(stderr, "Device '%s' not found\n", dev_name ? dev_name : "any");
        ibv_free_device_list(dev_list);
        return 1;
    }

    printf("Device: %s (port %u)\n", ibv_get_device_name(dev), port_num);

    ctx = ibv_open_device(dev);
    ibv_free_device_list(dev_list);
    if (!ctx) {
        perror("ibv_open_device");
        return 1;
    }

    struct ibv_port_attr attr;
    if (ibv_query_port(ctx, port_num, &attr) != 0) {
        fprintf(stderr, "ibv_query_port failed\n");
        ibv_close_device(ctx);
        return 1;
    }

    printf("Port state: %s  LID: %u\n",
           attr.state == IBV_PORT_ACTIVE ? "ACTIVE" :
           (attr.state == IBV_PORT_ARMED ? "ARMED" :
            (attr.state == IBV_PORT_DOWN ? "DOWN" : "OTHER")),
           attr.lid);
    printf("\n");

    union ibv_gid gid;
    int any_valid = 0;

    for (int i = 0; i < 64; i++) {
        if (ibv_query_gid(ctx, port_num, i, &gid) != 0)
            break;

        static const uint8_t zeros[16] = {0};
        int is_zero = (memcmp(gid.raw, zeros, 16) == 0);
        int is_linklocal = (gid.raw[0] == 0xfe && (gid.raw[1] & 0xc0) == 0x80);
        int is_ipv4_mapped = (memcmp(gid.raw, zeros, 10) == 0 &&
                              gid.raw[10] == 0xff && gid.raw[11] == 0xfe);

        const char *type = "routable";
        if (is_zero) type = "empty";
        else if (is_linklocal) type = "link-local";
        else if (is_ipv4_mapped) type = "ipv4-mapped";

        printf("  [%2d] %02x%02x:%02x%02x:%02x%02x:%02x%02x:"
               "%02x%02x:%02x%02x:%02x%02x:%02x%02x  %-14s",
               i,
               gid.raw[0], gid.raw[1],
               gid.raw[2], gid.raw[3],
               gid.raw[4], gid.raw[5],
               gid.raw[6], gid.raw[7],
               gid.raw[8], gid.raw[9],
               gid.raw[10], gid.raw[11],
               gid.raw[12], gid.raw[13],
               gid.raw[14], gid.raw[15],
               type);

        if (is_ipv4_mapped) {
            uint8_t a = gid.raw[12], b = gid.raw[13];
            uint8_t c = gid.raw[14], d = gid.raw[15];
            printf(" (%u.%u.%u.%u)", a, b, c, d);
        }

        if (!is_zero && !is_linklocal)
            any_valid = 1;

        printf("\n");
    }

    if (any_valid)
        printf("\nUse a 'routable' index for RNET_GID_INDEX.\n");
    else
        printf("\nNo routable GID found. Check RoCE/iwarp configuration.\n");

    ibv_close_device(ctx);
    return 0;
}
