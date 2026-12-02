#include "transport.h"
#include <arpa/inet.h>
#include <errno.h>
#include <poll.h>
#include <string.h>
#include <sys/socket.h>
#include <netinet/tcp.h>
#include <sys/time.h>
#include <unistd.h>

static void socket_options(int fd) {
    int yes = 1;
    struct timeval timeout = {.tv_sec = 60};
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
}
static struct sockaddr_in address(const char *ip, unsigned port) {
    struct sockaddr_in a = {.sin_family = AF_INET, .sin_port = htons((uint16_t)port)};
    if (inet_pton(AF_INET, ip, &a.sin_addr) != 1)
        ta_die("Invalid IPv4 %s", ip);
    return a;
}
int ta_socket_connect(const char *ip, unsigned port, uint64_t timeout) {
    uint64_t start = ta_now();
    struct sockaddr_in a = address(ip, port);
    while (!atomic_load(&ta_stopped) && ta_now() - start < timeout) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0)
            ta_die("socket: %s", strerror(errno));
        if (connect(fd, (void *)&a, sizeof(a)) == 0) {
            socket_options(fd);
            return fd;
        }
        close(fd);
        ta_sleep(100000000);
    }
    ta_die("Connection to %s:%u timed out", ip, port);
    return -1;
}
int ta_socket_listen(const char *ip, unsigned port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0), yes = 1;
    if (fd < 0)
        ta_die("socket failed");
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    struct sockaddr_in a = address(ip, port);
    if (bind(fd, (void *)&a, sizeof(a)) || listen(fd, 1))
        ta_die("listen %s:%u: %s", ip, port, strerror(errno));
    fprintf(stderr, "LISTEN %s:%u\n", ip, port);
    fflush(stderr);
    int peer = accept(fd, NULL, NULL);
    close(fd);
    if (peer < 0)
        ta_die("accept failed");
    socket_options(peer);
    return peer;
}
void ta_read_all(int fd, void *buf, size_t bytes) {
    size_t off = 0;
    while (off < bytes) {
        ssize_t n = read(fd, (char *)buf + off, bytes - off);
        if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) {
            if (atomic_load(&ta_stopped))
                ta_die("Transport interrupted");
            continue;
        }
        if (n <= 0)
            ta_die("Transport read failed: %s", n == 0 ? "peer closed" : strerror(errno));
        off += (size_t)n;
    }
}
void ta_write_all(int fd, const void *buf, size_t bytes) {
    size_t off = 0;
    while (off < bytes) {
        ssize_t n = write(fd, (const char *)buf + off, bytes - off);
        if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) {
            if (atomic_load(&ta_stopped))
                ta_die("Transport interrupted");
            continue;
        }
        if (n <= 0)
            ta_die("Transport write failed: %s", strerror(errno));
        off += (size_t)n;
    }
}
bool ta_readable(int fd) {
    struct pollfd p = {.fd = fd, .events = POLLIN};
    int n = poll(&p, 1, 0);
    if (n < 0 && errno != EINTR)
        ta_die("poll failed");
    return n > 0;
}
ta_message ta_msg(const ta_config *c, unsigned type) {
    return (ta_message){
        .magic = TA_MAGIC, .version = TA_VERSION, .type = type, .run_id = c->run_id};
}
void ta_message_check(const ta_config *c, const ta_message *m) {
    if (m->magic != TA_MAGIC || m->version != TA_VERSION || m->run_id != c->run_id ||
        m->type < TA_HELLO || m->type > TA_WARMUP || m->slot >= c->slots || m->lane >= c->workers ||
        m->phase >= c->nphases || m->count > c->block_bytes / sizeof(kv_pair_t))
        ta_die("Invalid protocol message");
}
