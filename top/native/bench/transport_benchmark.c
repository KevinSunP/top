#include <errno.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include <doca_error.h>
#include <doca_log.h>
#include <doca_mmap.h>

#include <lib_wrappers/cc_common.h>
#include <lib_wrappers/dma_common.h>
#include <lib_wrappers/doca_core_common.h>

DOCA_LOG_REGISTER(WRAPPER_PERF_TEST);

#define DEFAULT_DMA_SIZE   (64UL << 20)
#define DEFAULT_BLOCK_SIZE (64UL << 10)
#define DEFAULT_ITERS      4096U
#define DEFAULT_SERVER_NAME "top_wrapper_perf"
#define MAX_EXPORT_DESC    (CC_MAX_MSG_SIZE - 32)

/* sweep constants */
#define MAX_SWEEP_SIZES     64
#define SWEEP_COMCH_NSTEPS  8
#define SWEEP_DMA_MIN_BLOCK 512U

enum perf_msg_type {
	PERF_MSG_EXPORT = 1,
	PERF_MSG_READY,
	PERF_MSG_CMD,
	PERF_MSG_DATA,
	PERF_MSG_FIN,
	PERF_MSG_RESULT,
	PERF_MSG_STOP,
};

enum perf_mode {
	PERF_COMCH_H2D = 1,
	PERF_COMCH_D2H,
	PERF_COMCH_BIDIR,
	PERF_DMA_H2D,
	PERF_DMA_D2H,
	PERF_DMA_BIDIR,
};

struct perf_msg {
	uint32_t type;
	uint32_t mode;
	uint32_t seq;
	uint32_t iters;
	uint32_t block_size;
	uint32_t payload_len;
	uint32_t ok;
	double   seconds;
	uint64_t bytes;
	uint64_t remote_addr;
	uint8_t  payload[MAX_EXPORT_DESC];
};

#define PERF_MSG_HDR_LEN     offsetof(struct perf_msg, payload)
#define PERF_MSG_MAX_PAYLOAD (CC_MAX_MSG_SIZE - PERF_MSG_HDR_LEN)

struct perf_cfg {
	bool        is_host;
	bool        sweep;
	const char *cc_dev;
	const char *cc_rep;
	const char *dma_dev;
	const char *server_name;
	size_t      dma_size;
	size_t      block_size;
	uint32_t    iters;
};

struct comch_runtime {
	cc_state_t                  *cc;
	struct doca_comch_connection **peer;
	struct queued_msg {
		struct perf_msg  msg;
		size_t           len;
		struct queued_msg *next;
	} *queued_head, *queued_tail;
	struct retained_alloc {
		void                  *ptr;
		struct retained_alloc *next;
	} *retained_allocs;
};

/* ---------- timing ---------- */

static double
now_sec(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (double)ts.tv_sec + (double)ts.tv_nsec / 1000000000.0;
}

static double
bytes_per_sec_to_gbps(double bytes_per_sec)
{
	return (bytes_per_sec * 8.0) / 1000000000.0;
}

/* ---------- pattern helpers ---------- */

/*
 * Fill buf[0..len) with a deterministic byte pattern.
 * buf[i] = (uint8_t)(seed + i*131 + (i>>7))
 * The pattern encodes the ABSOLUTE buffer position i, so a block at global
 * offset `off` inside a larger buffer filled with fill_pattern(base, ..., seed)
 * satisfies: base[off+i] = (uint8_t)(seed + (off+i)*131 + ((off+i)>>7)).
 */
static void
fill_pattern(uint8_t *buf, size_t len, uint32_t seed)
{
	size_t i;

	for (i = 0; i < len; ++i)
		buf[i] = (uint8_t)(seed + (uint32_t)i * 131u + ((uint32_t)i >> 7));
}

/*
 * Verify buf[0..len) against the same pattern at global_offset.
 * Expected: buf[i] == (uint8_t)(seed + (global_offset+i)*131 + ((global_offset+i)>>7))
 *
 * Pass global_offset=0 when the buffer was independently filled with
 * fill_pattern(buf, len, seed) (e.g. Comch payload).
 *
 * Pass global_offset=off when buf points into a larger buffer that was filled
 * as fill_pattern(base, total, seed) and buf == base+off.
 */
static int
check_pattern(const uint8_t *buf, size_t len, uint32_t seed, size_t global_offset)
{
	size_t i;

	for (i = 0; i < len; ++i) {
		size_t   pos      = global_offset + i;
		uint8_t  expected = (uint8_t)(seed + (uint32_t)pos * 131u + ((uint32_t)pos >> 7));

		if (buf[i] != expected)
			return -1;
	}
	return 0;
}

/* ---------- DMA offset helpers ---------- */

static size_t
block_offset(uint32_t seq, size_t block_size, size_t dma_size)
{
	size_t blocks = dma_size / block_size;

	if (blocks == 0)
		return 0;
	return ((size_t)seq * 1103515245u + 12345u) % blocks * block_size;
}

static size_t
dma_offset(uint32_t seq, size_t block_size, size_t dma_size, enum perf_mode mode, bool d2h)
{
	size_t blocks = dma_size / block_size;
	size_t half_blocks;
	size_t slot;

	if (blocks == 0)
		return 0;
	if (mode != PERF_DMA_BIDIR)
		return block_offset(seq, block_size, dma_size);

	half_blocks = blocks / 2;
	if (half_blocks == 0)
		return 0;

	slot = ((size_t)(seq >> 1) * 1103515245u + 12345u) % half_blocks;
	return ((d2h ? half_blocks : 0) + slot) * block_size;
}

/* ---------- comch_runtime ---------- */

static doca_error_t
comch_runtime_init(struct comch_runtime *rt, cc_state_t *cc,
		   struct doca_comch_connection **peer, uint32_t pending_cap)
{
	(void)pending_cap;
	memset(rt, 0, sizeof(*rt));
	rt->cc   = cc;
	rt->peer = peer;
	return DOCA_SUCCESS;
}

static void
comch_runtime_cleanup(struct comch_runtime *rt)
{
	struct retained_alloc *node = rt->retained_allocs;

	while (node != NULL) {
		struct retained_alloc *next = node->next;

		free(node->ptr);
		free(node);
		node = next;
	}
	rt->retained_allocs = NULL;

	while (rt->queued_head != NULL) {
		struct queued_msg *next = rt->queued_head->next;

		free(rt->queued_head);
		rt->queued_head = next;
	}
	rt->queued_tail = NULL;
}

static void *
comch_runtime_alloc_persistent(struct comch_runtime *rt, size_t size)
{
	struct retained_alloc *node;
	void *ptr;

	node = malloc(sizeof(*node));
	if (node == NULL)
		return NULL;

	ptr = calloc(1, size);
	if (ptr == NULL) {
		free(node);
		return NULL;
	}

	node->ptr           = ptr;
	node->next          = rt->retained_allocs;
	rt->retained_allocs = node;
	return ptr;
}

static void
comch_runtime_queue_msg(struct comch_runtime *rt, const struct perf_msg *msg, size_t len)
{
	struct queued_msg *queued;

	queued = malloc(sizeof(*queued));
	if (queued == NULL)
		return;

	memcpy(&queued->msg, msg, sizeof(*msg));
	queued->len  = len;
	queued->next = NULL;
	if (rt->queued_tail != NULL)
		rt->queued_tail->next = queued;
	else
		rt->queued_head = queued;
	rt->queued_tail = queued;
}

static int
comch_runtime_queue_msg_front(struct comch_runtime *rt, const struct perf_msg *msg, size_t len)
{
	struct queued_msg *queued;

	queued = malloc(sizeof(*queued));
	if (queued == NULL)
		return -1;

	memcpy(&queued->msg, msg, sizeof(*msg));
	queued->len  = len;
	queued->next = rt->queued_head;
	rt->queued_head = queued;
	if (rt->queued_tail == NULL)
		rt->queued_tail = queued;
	return 0;
}

static int
comch_runtime_pop_msg(struct comch_runtime *rt, struct perf_msg *msg, size_t *len)
{
	struct queued_msg *queued = rt->queued_head;

	if (queued == NULL)
		return 0;

	rt->queued_head = queued->next;
	if (rt->queued_head == NULL)
		rt->queued_tail = NULL;

	if (msg != NULL)
		memcpy(msg, &queued->msg, sizeof(*msg));
	if (len != NULL)
		*len = queued->len;
	free(queued);
	return 1;
}

static void
comch_poll_local(struct comch_runtime *rt)
{
	struct perf_msg msg;
	size_t len = sizeof(msg);

	if (cc_recv_msg(rt->cc, &msg, &len, rt->peer) == DOCA_SUCCESS)
		comch_runtime_queue_msg(rt, &msg, len);
}

/*
 * Wait until all in-flight sends have locally completed, then free retained
 * allocations.  Safe to call after a synchronized exchange (e.g. after
 * receiving a RESULT message) to bound memory usage across sweep iterations.
 */
static void
comch_runtime_drain_and_free(struct comch_runtime *rt)
{
	struct timespec      ts   = {.tv_nsec = SLEEP_IN_NANOS};
	struct retained_alloc *node, *next;

	while (__atomic_load_n(&rt->cc->inflight_sends, __ATOMIC_SEQ_CST) > 0) {
		comch_poll_local(rt);
		nanosleep(&ts, NULL);
	}

	node = rt->retained_allocs;
	while (node != NULL) {
		next = node->next;
		free(node->ptr);
		free(node);
		node = next;
	}
	rt->retained_allocs = NULL;
}

/* ---------- send / recv primitives ---------- */

static doca_error_t
send_sync(struct comch_runtime *rt, struct perf_msg *msg, size_t len)
{
	doca_error_t result;
	uint8_t     *stable_buf;

	stable_buf = comch_runtime_alloc_persistent(rt, len);
	if (stable_buf == NULL)
		return DOCA_ERROR_NO_MEMORY;
	memcpy(stable_buf, msg, len);

	do {
		result = cc_send_msg(rt->cc, stable_buf, len, rt->peer,
				     (union doca_data){.u64 = 0});
		if (result == DOCA_ERROR_AGAIN) {
			comch_poll_local(rt);
			struct timespec ts = {.tv_nsec = SLEEP_IN_NANOS};
			nanosleep(&ts, NULL);
		}
	} while (result == DOCA_ERROR_AGAIN);

	return result;
}

static doca_error_t
recv_blocking(struct comch_runtime *rt, struct perf_msg *msg, size_t *len)
{
	doca_error_t result;

	if (comch_runtime_pop_msg(rt, msg, len) != 0)
		return DOCA_SUCCESS;

	do {
		*len   = sizeof(*msg);
		result = cc_recv_msg(rt->cc, msg, len, rt->peer);
		if (result == DOCA_ERROR_AGAIN) {
			struct timespec ts = {.tv_nsec = SLEEP_IN_NANOS};
			nanosleep(&ts, NULL);
		}
	} while (result == DOCA_ERROR_AGAIN);

	return result;
}

/* ---------- message helpers ---------- */

static size_t
perf_msg_data_len(uint32_t payload_len)
{
	return PERF_MSG_HDR_LEN + payload_len;
}

static int
verify_data_msg(const struct perf_msg *msg, size_t len, uint32_t payload_len, uint32_t seed)
{
	if (msg->type != PERF_MSG_DATA)
		return -1;
	if (msg->payload_len != payload_len)
		return -1;
	if (payload_len > sizeof(msg->payload))
		return -1;
	if (len != perf_msg_data_len(payload_len))
		return -1;
	/* Comch payloads are filled from index 0, so global_offset=0 */
	return check_pattern(msg->payload, payload_len, seed, 0);
}

/* ---------- Comch benchmark workers ---------- */

static int
run_comch_sender(struct comch_runtime *rt, uint32_t iters, uint32_t payload_len, uint32_t seed)
{
	struct perf_msg *msgs;
	struct perf_msg *fin;
	uint32_t         i;
	doca_error_t     result;
	size_t           data_len = perf_msg_data_len(payload_len);

	msgs = comch_runtime_alloc_persistent(rt, sizeof(*msgs) * ((size_t)iters + 1));
	if (msgs == NULL)
		return -1;

	for (i = 0; i < iters; ++i) {
		memset(&msgs[i], 0, sizeof(msgs[i]));
		msgs[i].type        = PERF_MSG_DATA;
		msgs[i].payload_len = payload_len;
		msgs[i].seq         = i;
		fill_pattern(msgs[i].payload, payload_len, seed);
		do {
			result = cc_send_msg(rt->cc, &msgs[i], data_len, rt->peer,
					     (union doca_data){.u64 = i});
			if (result == DOCA_ERROR_AGAIN) {
				struct timespec ts = {.tv_nsec = SLEEP_IN_NANOS};
				comch_poll_local(rt);
				nanosleep(&ts, NULL);
			}
		} while (result == DOCA_ERROR_AGAIN);
		if (result != DOCA_SUCCESS)
			return -1;
	}

	fin = &msgs[iters];
	memset(fin, 0, sizeof(*fin));
	fin->type = PERF_MSG_FIN;
	fin->seq  = i;
	result = send_sync(rt, fin, sizeof(*fin) - sizeof(fin->payload));
	if (result != DOCA_SUCCESS)
		return -1;

	return 0;
}

static int
run_comch_receiver(struct comch_runtime *rt, uint32_t expected_count,
		   uint32_t payload_len, uint32_t seed, uint32_t *received_count)
{
	struct perf_msg msg;
	struct perf_msg deferred_msg;
	size_t          len;
	size_t          deferred_len = 0;
	uint32_t        got          = 0;
	bool            have_deferred = false;

	for (;;) {
		if (recv_blocking(rt, &msg, &len) != DOCA_SUCCESS)
			return -1;
		if (msg.type == PERF_MSG_DATA) {
			if (verify_data_msg(&msg, len, payload_len, seed) != 0)
				return -1;
			++got;
		} else if (msg.type == PERF_MSG_FIN) {
			break;
		} else {
			if (have_deferred)
				return -1;
			memcpy(&deferred_msg, &msg, sizeof(msg));
			deferred_len  = len;
			have_deferred = true;
		}
	}

	if (have_deferred && comch_runtime_queue_msg_front(rt, &deferred_msg, deferred_len) != 0)
		return -1;
	if (received_count != NULL)
		*received_count = got;
	return (got == expected_count) ? 0 : -1;
}

static int
run_comch_bidir(struct comch_runtime *rt, uint32_t iters, uint32_t payload_len)
{
	struct perf_msg *tx_msgs;
	struct perf_msg  rx;
	size_t           len;
	uint32_t         sent = 0, received = 0;
	bool             fin_sent = false, fin_received = false;
	doca_error_t     result;

	tx_msgs = comch_runtime_alloc_persistent(rt, sizeof(*tx_msgs) * ((size_t)iters + 1));
	if (tx_msgs == NULL)
		return -1;

	while (!fin_sent || !fin_received) {
		if (sent < iters) {
			memset(&tx_msgs[sent], 0, sizeof(tx_msgs[sent]));
			tx_msgs[sent].type        = PERF_MSG_DATA;
			tx_msgs[sent].payload_len = payload_len;
			tx_msgs[sent].seq         = sent;
			fill_pattern(tx_msgs[sent].payload, payload_len, 0x52);
			result = cc_send_msg(rt->cc, &tx_msgs[sent],
					     perf_msg_data_len(payload_len),
					     rt->peer, (union doca_data){.u64 = sent});
			if (result == DOCA_SUCCESS)
				++sent;
			else if (result == DOCA_ERROR_AGAIN)
				comch_poll_local(rt);
			else
				return -1;
		} else if (!fin_sent) {
			memset(&tx_msgs[iters], 0, sizeof(tx_msgs[iters]));
			tx_msgs[iters].type = PERF_MSG_FIN;
			tx_msgs[iters].seq  = sent;
			result = send_sync(rt, &tx_msgs[iters],
					   sizeof(tx_msgs[iters]) - sizeof(tx_msgs[iters].payload));
			if (result != DOCA_SUCCESS)
				return -1;
			fin_sent = true;
		}

		len    = sizeof(rx);
		if (comch_runtime_pop_msg(rt, &rx, &len) != 0)
			result = DOCA_SUCCESS;
		else
			result = cc_recv_msg(rt->cc, &rx, &len, rt->peer);
		if (result == DOCA_SUCCESS && rx.type == PERF_MSG_DATA) {
			if (verify_data_msg(&rx, len, payload_len, 0x52) != 0)
				return -1;
			++received;
		} else if (result == DOCA_SUCCESS && rx.type == PERF_MSG_FIN) {
			fin_received = true;
		} else if (result != DOCA_SUCCESS && result != DOCA_ERROR_AGAIN) {
			return -1;
		}
	}

	return (sent == iters && received == iters) ? 0 : -1;
}

/* ---------- DMA benchmark worker ---------- */

static doca_error_t
send_result(struct comch_runtime *rt, enum perf_mode mode, uint64_t bytes, double seconds, bool ok)
{
	struct perf_msg msg;

	memset(&msg, 0, sizeof(msg));
	msg.type    = PERF_MSG_RESULT;
	msg.mode    = (uint32_t)mode;
	msg.bytes   = bytes;
	msg.seconds = seconds;
	msg.ok      = ok ? 1U : 0U;
	return send_sync(rt, &msg, sizeof(msg) - sizeof(msg.payload));
}

static int
run_dma(dma_state_t *dma, struct doca_mmap *local_mmap, uint8_t *local_base,
	struct doca_mmap *remote_mmap, uint8_t *remote_base, size_t dma_size,
	size_t block_size, uint32_t iters, enum perf_mode mode)
{
	uint32_t     submitted = 0, completed = 0;
	doca_error_t result, comp_result;
	union doca_data user_data;
	const uint32_t  window = DMA_MAX_BUF_INV_ELEMENT / 2;

	while (completed < iters) {
		while (submitted < iters && submitted - completed < window) {
			bool   d2h = (mode == PERF_DMA_D2H) ||
				     (mode == PERF_DMA_BIDIR && (submitted & 1U));
			size_t off = dma_offset(submitted, block_size, dma_size, mode, d2h);
			const void          *src      = d2h ? (void *)(local_base + off) : (void *)(remote_base + off);
			void                *dst      = d2h ? (void *)(remote_base + off) : (void *)(local_base + off);
			struct doca_mmap    *src_mmap = d2h ? local_mmap : remote_mmap;
			struct doca_mmap    *dst_mmap = d2h ? remote_mmap : local_mmap;

			result = dma_submit_task(dma, src, dst, block_size, src_mmap, dst_mmap,
						 (union doca_data){.u64 = submitted});
			if (result == DOCA_ERROR_AGAIN || result == DOCA_ERROR_NO_MEMORY)
				break;
			if (result != DOCA_SUCCESS) {
				DOCA_LOG_ERR("DMA submit failed: %s", doca_error_get_descr(result));
				return -1;
			}
			++submitted;
		}

		result = dma_grab_completion(dma, &comp_result, &user_data);
		if (result == DOCA_ERROR_AGAIN)
			continue;
		if (result != DOCA_SUCCESS || comp_result != DOCA_SUCCESS) {
			DOCA_LOG_ERR("DMA completion failed: grab=%s task=%s",
				     doca_error_get_descr(result),
				     doca_error_get_descr(comp_result));
			return -1;
		}
		++completed;
	}
	return 0;
}

/* ---------- sweep size builders ---------- */

/*
 * Build 'SWEEP_COMCH_NSTEPS' linearly spaced Comch payload sizes from
 * 64 bytes up to max_payload (inclusive).  Returns the count of sizes filled.
 */
static int
build_comch_sweep_sizes(uint32_t *out, uint32_t max_payload)
{
	uint32_t min_sz = 64;
	uint32_t step;
	int      i;

	if (max_payload == 0)
		return 0;
	if (max_payload <= min_sz) {
		out[0] = max_payload;
		return 1;
	}

	step = (max_payload - min_sz) / (SWEEP_COMCH_NSTEPS - 1);
	if (step == 0)
		step = 1;

	for (i = 0; i < SWEEP_COMCH_NSTEPS - 1; ++i)
		out[i] = min_sz + (uint32_t)i * step;
	out[SWEEP_COMCH_NSTEPS - 1] = max_payload;
	return SWEEP_COMCH_NSTEPS;
}

/*
 * Build DMA block sizes as powers of two from SWEEP_DMA_MIN_BLOCK up to
 * max_block (inclusive).  Returns the count filled.
 */
static int
build_dma_sweep_sizes(size_t *out, size_t max_block)
{
	size_t s;
	int    count = 0;

	for (s = SWEEP_DMA_MIN_BLOCK; s <= max_block && count < MAX_SWEEP_SIZES; s *= 2)
		out[count++] = s;
	return count;
}

/* ---------- sweep table output ---------- */

static void
print_comch_sweep_header(enum perf_mode mode)
{
	const char *name = (mode == PERF_COMCH_H2D) ? "H2D" :
			   (mode == PERF_COMCH_D2H) ? "D2H" : "bidir";

	printf("\n--- Comch %s Bandwidth Sweep ---\n", name);
	printf(" %8s  %12s  %14s  %14s\n",
	       "#bytes", "#iterations", "BW avg[Gbps]", "MsgRate[Mpps]");
	printf(" %8s  %12s  %14s  %14s\n",
	       "------", "-----------", "------------", "-------------");
}

static void
print_comch_sweep_row(uint32_t payload_len, uint32_t iters, double t0, double t1,
		      enum perf_mode mode)
{
	double elapsed = t1 - t0;
	double factor  = (mode == PERF_COMCH_BIDIR) ? 2.0 : 1.0;
	double bw      = bytes_per_sec_to_gbps(factor * (double)iters * payload_len / elapsed);
	double mpps    = factor * (double)iters / elapsed / 1e6;

	printf(" %8u  %12u  %14.3f  %14.4f\n", payload_len, iters, bw, mpps);
}

static void
print_dma_sweep_header(enum perf_mode mode)
{
	const char *name = (mode == PERF_DMA_H2D) ? "H2D" :
			   (mode == PERF_DMA_D2H) ? "D2H" : "bidir";

	printf("\n--- DMA %s Bandwidth Sweep ---\n", name);
	printf(" %12s  %12s  %14s  %8s\n",
	       "#bytes", "#iterations", "BW[Gbps]", "verify");
	printf(" %12s  %12s  %14s  %8s\n",
	       "------", "-----------", "--------", "------");
}

static void
print_dma_sweep_row(size_t block_size, uint32_t iters, double bw, bool ok)
{
	if (ok)
		printf(" %12zu  %12u  %14.3f  %8s\n", block_size, iters, bw, "ok");
	else
		printf(" %12zu  %12u  %14s  %8s\n",   block_size, iters, "N/A", "FAIL");
}

/* ---------- arg parsing ---------- */

static int
parse_args(int argc, char **argv, struct perf_cfg *cfg)
{
	int i;

	memset(cfg, 0, sizeof(*cfg));
	cfg->server_name = DEFAULT_SERVER_NAME;
	cfg->dma_size    = DEFAULT_DMA_SIZE;
	cfg->block_size  = DEFAULT_BLOCK_SIZE;
	cfg->iters       = DEFAULT_ITERS;

	for (i = 1; i < argc; ++i) {
		if (strcmp(argv[i], "--role") == 0 && i + 1 < argc) {
			++i;
			if (strcmp(argv[i], "host") == 0)
				cfg->is_host = true;
			else if (strcmp(argv[i], "dpu") == 0)
				cfg->is_host = false;
			else
				return -1;
		} else if (strcmp(argv[i], "--cc-dev") == 0 && i + 1 < argc) {
			cfg->cc_dev = argv[++i];
		} else if (strcmp(argv[i], "--cc-rep") == 0 && i + 1 < argc) {
			cfg->cc_rep = argv[++i];
		} else if (strcmp(argv[i], "--dma-dev") == 0 && i + 1 < argc) {
			cfg->dma_dev = argv[++i];
		} else if (strcmp(argv[i], "--server-name") == 0 && i + 1 < argc) {
			cfg->server_name = argv[++i];
		} else if (strcmp(argv[i], "--dma-size") == 0 && i + 1 < argc) {
			cfg->dma_size = strtoull(argv[++i], NULL, 0);
		} else if (strcmp(argv[i], "--block-size") == 0 && i + 1 < argc) {
			cfg->block_size = strtoull(argv[++i], NULL, 0);
		} else if (strcmp(argv[i], "--iters") == 0 && i + 1 < argc) {
			cfg->iters = (uint32_t)strtoul(argv[++i], NULL, 0);
		} else if (strcmp(argv[i], "--sweep") == 0) {
			cfg->sweep = true;
		} else {
			return -1;
		}
	}

	if (cfg->cc_dev == NULL || cfg->dma_dev == NULL)
		return -1;
	if (!cfg->is_host && cfg->cc_rep == NULL)
		return -1;
	if (cfg->block_size == 0 || cfg->dma_size < cfg->block_size)
		return -1;
	return 0;
}

/* =========================================================
 * HOST side
 * ========================================================= */

/*
 * Run one Comch benchmark (H2D, D2H, or bidir) for a single payload size.
 * Sends CMD, runs local work, waits for DPU RESULT.
 * Returns 0 on success, fills t0/t1 with wall-clock endpoints.
 */
static int
host_comch_one(struct comch_runtime *rt, enum perf_mode mode,
	       uint32_t iters, uint32_t payload_len,
	       double *t0_out, double *t1_out)
{
	struct perf_msg msg;
	size_t          len;
	double          t0, t1;
	uint32_t        recv_count = 0;
	int             ret;

	msg.type       = PERF_MSG_CMD;
	msg.mode       = (uint32_t)mode;
	msg.iters      = iters;
	msg.block_size = payload_len;
	memset(msg.payload, 0, sizeof(msg.payload));
	msg.payload_len = 0;
	msg.seq         = 0;
	msg.ok          = 0;
	msg.seconds     = 0;
	msg.bytes       = 0;
	msg.remote_addr = 0;

	if (send_sync(rt, &msg, sizeof(msg) - sizeof(msg.payload)) != DOCA_SUCCESS)
		return -1;

	t0  = now_sec();
	ret = -1;

	switch (mode) {
	case PERF_COMCH_H2D:
		ret = run_comch_sender(rt, iters, payload_len, 0x51);
		break;
	case PERF_COMCH_D2H:
		ret = run_comch_receiver(rt, iters, payload_len, 0x51, &recv_count);
		break;
	case PERF_COMCH_BIDIR:
		ret = run_comch_bidir(rt, iters, payload_len);
		break;
	default:
		return -1;
	}

	if (ret != 0)
		return -1;

	if (recv_blocking(rt, &msg, &len) != DOCA_SUCCESS)
		return -1;
	if (msg.type != PERF_MSG_RESULT || msg.mode != (uint32_t)mode || msg.ok == 0)
		return -1;

	t1 = now_sec();
	*t0_out = t0;
	*t1_out = t1;
	return 0;
}

/*
 * Run one DMA benchmark for a single block size.
 * Sends CMD, waits for DPU RESULT (DPU performs the DMA), then verifies
 * host-side memory for D2H / bidir.
 * Returns 0 on success; fills bw_out (Gbps) and ok_out.
 */
static int
host_dma_one(struct comch_runtime *rt, uint8_t *host_mem, size_t dma_size,
	     enum perf_mode mode, uint32_t iters, size_t block_size,
	     double *bw_out, bool *ok_out)
{
	struct perf_msg msg;
	size_t          len;
	bool            host_verify = true;

	fill_pattern(host_mem, dma_size, 0x11);

	memset(&msg, 0, sizeof(msg));
	msg.type       = PERF_MSG_CMD;
	msg.mode       = (uint32_t)mode;
	msg.iters      = iters;
	msg.block_size = (uint32_t)block_size;

	if (send_sync(rt, &msg, sizeof(msg) - sizeof(msg.payload)) != DOCA_SUCCESS)
		return -1;
	if (recv_blocking(rt, &msg, &len) != DOCA_SUCCESS)
		return -1;

	/* Verify host memory for D2H and bidir (the DPU wrote to it) */
	if (mode == PERF_DMA_D2H || mode == PERF_DMA_BIDIR) {
		/*
		 * For D2H: seq=0 is the first (and guaranteed) D2H op.
		 * For bidir: seq=1 is the first D2H op (odd seqs are D2H).
		 * Check that specific block — it was definitely written.
		 */
		uint32_t first_d2h_seq = (mode == PERF_DMA_BIDIR) ? 1 : 0;
		size_t   verify_off    = dma_offset(first_d2h_seq, block_size, dma_size, mode, true);

		host_verify = (check_pattern(host_mem + verify_off, block_size, 0x91, verify_off) == 0);
	}

	if (msg.type != PERF_MSG_RESULT || msg.mode != (uint32_t)mode)
		return -1;

	*ok_out  = (msg.ok != 0) && host_verify;
	*bw_out  = bytes_per_sec_to_gbps((double)msg.bytes / msg.seconds);
	return 0;
}

static int
run_host(struct perf_cfg *cfg)
{
	cc_state_t                    cc;
	dma_state_t                   dma;
	struct comch_runtime          cc_rt   = {0};
	struct doca_dev              *cc_dev  = NULL;
	struct doca_comch_connection *peer    = NULL;
	struct doca_mmap             *host_mmap = NULL;
	uint8_t                      *host_mem  = NULL;
	const void                   *export_desc = NULL;
	size_t                        export_len  = 0;
	struct perf_msg               msg;
	size_t                        len;
	int                           ret = -1;

	uint32_t payload_len = (uint32_t)PERF_MSG_MAX_PAYLOAD;

	if (posix_memalign((void **)&host_mem, 4096, cfg->dma_size) != 0)
		return -1;
	fill_pattern(host_mem, cfg->dma_size, 0x11);

	if (dma_init(&dma) != DOCA_SUCCESS || dma_open_device(&dma, cfg->dma_dev) != DOCA_SUCCESS)
		goto out;
	if (core_mmap_create_by_addr(host_mem, cfg->dma_size, dma.dev,
	    DOCA_ACCESS_FLAG_LOCAL_READ_WRITE | DOCA_ACCESS_FLAG_PCI_READ_WRITE, &host_mmap) != DOCA_SUCCESS)
		goto out;
	if (doca_mmap_export_pci(host_mmap, dma.dev, &export_desc, &export_len) != DOCA_SUCCESS ||
	    export_len > PERF_MSG_MAX_PAYLOAD)
		goto out;
	if (cc_init(&cc, &cc_dev, cfg->cc_dev, cfg->server_name) != DOCA_SUCCESS ||
	    cc_client_connect(&cc, &peer) != DOCA_SUCCESS)
		goto out;
	if (comch_runtime_init(&cc_rt, &cc, &peer,
			       (cfg->iters < CC_MAX_QUEUE_SIZE ? cfg->iters : CC_MAX_QUEUE_SIZE) + 8) != DOCA_SUCCESS)
		goto out;

	/* Send memory export to DPU */
	memset(&msg, 0, sizeof(msg));
	msg.type        = PERF_MSG_EXPORT;
	msg.payload_len = (uint32_t)export_len;
	msg.block_size  = (uint32_t)cfg->block_size;
	msg.iters       = cfg->iters;
	msg.remote_addr = (uint64_t)(uintptr_t)host_mem;
	memcpy(msg.payload, export_desc, export_len);
	DOCA_LOG_INFO("Host: sending export descriptor (%zu bytes)", export_len);
	if (send_sync(&cc_rt, &msg, sizeof(msg) - sizeof(msg.payload) + export_len) != DOCA_SUCCESS)
		goto out;
	DOCA_LOG_INFO("Host: waiting for DPU ready");
	if (recv_blocking(&cc_rt, &msg, &len) != DOCA_SUCCESS || msg.type != PERF_MSG_READY)
		goto out;
	DOCA_LOG_INFO("Host: DPU ready, starting benchmarks");

	if (cfg->sweep) {
		/* ---- sweep mode ---- */
		uint32_t comch_sizes[MAX_SWEEP_SIZES];
		int      n_comch, n_dma_h2d_d2h, n_dma_bidir;
		int      i;
		enum perf_mode cm;

		/*
		 * Cap each DMA block size to the hardware's per-task limit.
		 * dma.max_buf_size is populated by dma_open_device from
		 * doca_dma_cap_task_memcpy_get_max_buf_size.
		 */
		size_t dma_max_single = (dma.max_buf_size < cfg->dma_size)
					? dma.max_buf_size : cfg->dma_size;
		size_t dma_sizes_hd[MAX_SWEEP_SIZES];
		size_t dma_sizes_bi[MAX_SWEEP_SIZES];

		n_comch       = build_comch_sweep_sizes(comch_sizes, (uint32_t)PERF_MSG_MAX_PAYLOAD);
		n_dma_h2d_d2h = build_dma_sweep_sizes(dma_sizes_hd, dma_max_single);
		n_dma_bidir   = build_dma_sweep_sizes(dma_sizes_bi, dma_max_single / 2);

		/* --- Comch sweeps (H2D, D2H, bidir) --- */
		for (cm = PERF_COMCH_H2D; cm <= PERF_COMCH_BIDIR; ++cm) {
			double t0, t1;

			print_comch_sweep_header(cm);
			for (i = 0; i < n_comch; ++i) {
				uint32_t pl = comch_sizes[i];

				if (host_comch_one(&cc_rt, cm, cfg->iters, pl, &t0, &t1) != 0) {
					fprintf(stderr, "Comch sweep failed at size %u\n", pl);
					goto out;
				}
				print_comch_sweep_row(pl, cfg->iters, t0, t1, cm);
				comch_runtime_drain_and_free(&cc_rt);
			}
		}

		/* --- DMA H2D sweep --- */
		{
			double bw;
			bool   ok;

			print_dma_sweep_header(PERF_DMA_H2D);
			for (i = 0; i < n_dma_h2d_d2h; ++i) {
				if (host_dma_one(&cc_rt, host_mem, cfg->dma_size,
						 PERF_DMA_H2D, cfg->iters, dma_sizes_hd[i],
						 &bw, &ok) != 0) {
					fprintf(stderr, "DMA H2D sweep failed at size %zu\n",
						dma_sizes_hd[i]);
					goto out;
				}
				print_dma_sweep_row(dma_sizes_hd[i], cfg->iters, bw, ok);
				comch_runtime_drain_and_free(&cc_rt);
				if (!ok)
					goto out;
			}

			/* --- DMA D2H sweep --- */
			print_dma_sweep_header(PERF_DMA_D2H);
			for (i = 0; i < n_dma_h2d_d2h; ++i) {
				if (host_dma_one(&cc_rt, host_mem, cfg->dma_size,
						 PERF_DMA_D2H, cfg->iters, dma_sizes_hd[i],
						 &bw, &ok) != 0) {
					fprintf(stderr, "DMA D2H sweep failed at size %zu\n",
						dma_sizes_hd[i]);
					goto out;
				}
				print_dma_sweep_row(dma_sizes_hd[i], cfg->iters, bw, ok);
				comch_runtime_drain_and_free(&cc_rt);
				if (!ok)
					goto out;
			}

			/* --- DMA bidir sweep --- */
			print_dma_sweep_header(PERF_DMA_BIDIR);
			for (i = 0; i < n_dma_bidir; ++i) {
				if (host_dma_one(&cc_rt, host_mem, cfg->dma_size,
						 PERF_DMA_BIDIR, cfg->iters, dma_sizes_bi[i],
						 &bw, &ok) != 0) {
					fprintf(stderr, "DMA bidir sweep failed at size %zu\n",
						dma_sizes_bi[i]);
					goto out;
				}
				print_dma_sweep_row(dma_sizes_bi[i], cfg->iters, bw, ok);
				comch_runtime_drain_and_free(&cc_rt);
				if (!ok)
					goto out;
			}
		}
		printf("\n");

	} else {
		/* ---- single-size mode (original behaviour) ---- */
		double   t0, t1;
		uint32_t recv_count = 0;

		/* Comch H2D */
		DOCA_LOG_INFO("Host: starting Comch H2D");
		msg.type = PERF_MSG_CMD; msg.mode = PERF_COMCH_H2D;
		msg.iters = cfg->iters; msg.block_size = payload_len;
		if (send_sync(&cc_rt, &msg, sizeof(msg) - sizeof(msg.payload)) != DOCA_SUCCESS)
			goto out;
		t0  = now_sec();
		ret = run_comch_sender(&cc_rt, cfg->iters, payload_len, 0x51);
		if (ret != 0) goto out;
		if (recv_blocking(&cc_rt, &msg, &len) != DOCA_SUCCESS) goto out;
		if (msg.type != PERF_MSG_RESULT || msg.mode != PERF_COMCH_H2D || msg.ok == 0) goto out;
		t1 = now_sec();
		printf("Comch H2D: %.3f Gbps\n",
		       bytes_per_sec_to_gbps(((double)cfg->iters * payload_len) / (t1 - t0)));
		comch_runtime_drain_and_free(&cc_rt);

		/* Comch D2H */
		DOCA_LOG_INFO("Host: starting Comch D2H");
		msg.type = PERF_MSG_CMD; msg.mode = PERF_COMCH_D2H;
		msg.iters = cfg->iters; msg.block_size = payload_len;
		if (send_sync(&cc_rt, &msg, sizeof(msg) - sizeof(msg.payload)) != DOCA_SUCCESS)
			goto out;
		t0  = now_sec();
		ret = run_comch_receiver(&cc_rt, cfg->iters, payload_len, 0x51, &recv_count);
		if (ret != 0) goto out;
		if (recv_blocking(&cc_rt, &msg, &len) != DOCA_SUCCESS) goto out;
		if (msg.type != PERF_MSG_RESULT || msg.mode != PERF_COMCH_D2H || msg.ok == 0) goto out;
		t1 = now_sec();
		printf("Comch D2H: %.3f Gbps\n",
		       bytes_per_sec_to_gbps(((double)cfg->iters * payload_len) / (t1 - t0)));
		comch_runtime_drain_and_free(&cc_rt);

		/* Comch bidir */
		DOCA_LOG_INFO("Host: starting Comch bidir");
		msg.type = PERF_MSG_CMD; msg.mode = PERF_COMCH_BIDIR;
		msg.iters = cfg->iters; msg.block_size = payload_len;
		if (send_sync(&cc_rt, &msg, sizeof(msg) - sizeof(msg.payload)) != DOCA_SUCCESS)
			goto out;
		t0  = now_sec();
		ret = run_comch_bidir(&cc_rt, cfg->iters, payload_len);
		if (ret != 0) goto out;
		if (recv_blocking(&cc_rt, &msg, &len) != DOCA_SUCCESS) goto out;
		if (msg.type != PERF_MSG_RESULT || msg.mode != PERF_COMCH_BIDIR || msg.ok == 0) goto out;
		t1 = now_sec();
		printf("Comch bidir aggregate: %.3f Gbps\n",
		       bytes_per_sec_to_gbps((2.0 * cfg->iters * payload_len) / (t1 - t0)));
		comch_runtime_drain_and_free(&cc_rt);

		/* DMA H2D, D2H, bidir */
		for (uint32_t mode = PERF_DMA_H2D; mode <= PERF_DMA_BIDIR; ++mode) {
			bool        host_verify = true;
			bool        phase_ok;
			size_t      block_size  = cfg->block_size;
			const char *mode_name   = (mode == PERF_DMA_H2D) ? "DMA H2D" :
						  (mode == PERF_DMA_D2H) ? "DMA D2H" : "DMA bidir";

			fill_pattern(host_mem, cfg->dma_size, 0x11);
			DOCA_LOG_INFO("Host: starting %s", mode_name);
			msg.type = PERF_MSG_CMD; msg.mode = mode;
			msg.iters = cfg->iters; msg.block_size = (uint32_t)block_size;
			if (send_sync(&cc_rt, &msg, sizeof(msg) - sizeof(msg.payload)) != DOCA_SUCCESS)
				goto out;
			if (recv_blocking(&cc_rt, &msg, &len) != DOCA_SUCCESS)
				goto out;

			if (mode == PERF_DMA_D2H || mode == PERF_DMA_BIDIR) {
				uint32_t first_d2h_seq = (mode == PERF_DMA_BIDIR) ? 1 : 0;
				size_t   verify_off    = dma_offset(first_d2h_seq, block_size,
								    cfg->dma_size,
								    (enum perf_mode)mode, true);
				host_verify = (check_pattern(host_mem + verify_off,
							     block_size, 0x91, verify_off) == 0);
			}

			phase_ok = (msg.type == PERF_MSG_RESULT &&
				    msg.mode  == mode           &&
				    msg.ok    != 0              &&
				    host_verify);

			printf("%s%s: %.3f Gbps verify=%s\n",
			       mode_name,
			       (mode == PERF_DMA_BIDIR) ? " aggregate" : "",
			       bytes_per_sec_to_gbps((double)msg.bytes / msg.seconds),
			       phase_ok ? "ok" : "fail");
			comch_runtime_drain_and_free(&cc_rt);
			if (!phase_ok)
				goto out;
		}
	}

	/* Done — tell DPU to stop */
	memset(&msg, 0, sizeof(msg));
	msg.type = PERF_MSG_STOP;
	if (send_sync(&cc_rt, &msg, sizeof(msg) - sizeof(msg.payload)) != DOCA_SUCCESS)
		goto out;
	comch_runtime_drain_and_free(&cc_rt);
	ret = 0;

out:
	cc_destroy(&cc, peer);
	comch_runtime_cleanup(&cc_rt);
	if (host_mmap != NULL)
		doca_mmap_destroy(host_mmap);
	dma_destroy(&dma);
	free(host_mem);
	return ret;
}

/* =========================================================
 * DPU side
 * ========================================================= */

static int
run_dpu(struct perf_cfg *cfg)
{
	cc_state_t                    cc;
	dma_state_t                   dma;
	struct comch_runtime          cc_rt    = {0};
	struct doca_dev              *cc_dev   = NULL;
	struct doca_dev_rep          *cc_rep   = NULL;
	struct doca_comch_connection *peer     = NULL;
	struct doca_mmap             *local_mmap  = NULL;
	struct doca_mmap             *remote_mmap = NULL;
	uint8_t                      *local_mem  = NULL;
	uint8_t                      *remote_base = NULL;
	size_t                        len;
	struct perf_msg               msg;
	double                        t0, t1;
	uint32_t                      recv_count = 0;
	bool                          had_error  = false;
	int                           ret        = -1;

	if (posix_memalign((void **)&local_mem, 4096, cfg->dma_size) != 0)
		return -1;
	fill_pattern(local_mem, cfg->dma_size, 0x91);

	if (dma_init(&dma) != DOCA_SUCCESS || dma_open_device(&dma, cfg->dma_dev) != DOCA_SUCCESS)
		goto out;
	if (core_mmap_create_by_addr(local_mem, cfg->dma_size, dma.dev,
	    DOCA_ACCESS_FLAG_LOCAL_READ_WRITE, &local_mmap) != DOCA_SUCCESS)
		goto out;
	if (cc_init_with_rep(&cc, &cc_dev, &cc_rep, cfg->cc_dev, cfg->cc_rep,
	    cfg->server_name) != DOCA_SUCCESS || cc_server_listen(&cc, &peer) != DOCA_SUCCESS)
		goto out;
	if (comch_runtime_init(&cc_rt, &cc, &peer,
			       (cfg->iters < CC_MAX_QUEUE_SIZE ? cfg->iters : CC_MAX_QUEUE_SIZE) + 8) != DOCA_SUCCESS)
		goto out;

	DOCA_LOG_INFO("DPU: waiting for export descriptor from host");
	if (recv_blocking(&cc_rt, &msg, &len) != DOCA_SUCCESS || msg.type != PERF_MSG_EXPORT)
		goto out;
	DOCA_LOG_INFO("DPU: received export descriptor (%u bytes)", msg.payload_len);
	if (doca_mmap_create_from_export(NULL, msg.payload, msg.payload_len, dma.dev, &remote_mmap) != DOCA_SUCCESS)
		goto out;
	remote_base = (uint8_t *)(uintptr_t)msg.remote_addr;

	msg.type = PERF_MSG_READY;
	DOCA_LOG_INFO("DPU: sending ready to host");
	if (send_sync(&cc_rt, &msg, sizeof(msg) - sizeof(msg.payload)) != DOCA_SUCCESS)
		goto out;

	for (;;) {
		if (recv_blocking(&cc_rt, &msg, &len) != DOCA_SUCCESS) {
			DOCA_LOG_ERR("DPU command loop receive failed");
			goto out;
		}

		if (msg.type == PERF_MSG_STOP)
			break;
		if (msg.type != PERF_MSG_CMD)
			continue;

		if (msg.mode == PERF_COMCH_H2D) {
			DOCA_LOG_INFO("DPU: running Comch H2D");
			t0  = now_sec();
			ret = run_comch_receiver(&cc_rt, msg.iters, msg.block_size, 0x51, &recv_count);
			t1  = now_sec();
			send_result(&cc_rt, PERF_COMCH_H2D,
				    (uint64_t)recv_count * msg.block_size, t1 - t0, ret == 0);
			if (ret != 0)
				had_error = true;

		} else if (msg.mode == PERF_COMCH_D2H) {
			DOCA_LOG_INFO("DPU: running Comch D2H");
			t0  = now_sec();
			ret = run_comch_sender(&cc_rt, msg.iters, msg.block_size, 0x51);
			t1  = now_sec();
			send_result(&cc_rt, PERF_COMCH_D2H,
				    (uint64_t)msg.iters * msg.block_size, t1 - t0, ret == 0);
			if (ret != 0)
				had_error = true;

		} else if (msg.mode == PERF_COMCH_BIDIR) {
			DOCA_LOG_INFO("DPU: running Comch bidir");
			t0  = now_sec();
			ret = run_comch_bidir(&cc_rt, msg.iters, msg.block_size);
			t1  = now_sec();
			send_result(&cc_rt, PERF_COMCH_BIDIR,
				    2ULL * msg.iters * msg.block_size, t1 - t0, ret == 0);
			if (ret != 0)
				had_error = true;

		} else if (msg.mode >= PERF_DMA_H2D && msg.mode <= PERF_DMA_BIDIR) {
			enum perf_mode mode      = (enum perf_mode)msg.mode;
			size_t         bsz       = msg.block_size;
			uint32_t       niters    = msg.iters;
			const char    *mode_name = (mode == PERF_DMA_H2D) ? "DMA H2D" :
						   (mode == PERF_DMA_D2H) ? "DMA D2H" : "DMA bidir";

			DOCA_LOG_INFO("DPU: running %s", mode_name);
			fill_pattern(local_mem, cfg->dma_size, 0x91);

			t0  = now_sec();
			ret = run_dma(&dma, local_mmap, local_mem, remote_mmap, remote_base,
				      cfg->dma_size, bsz, niters, mode);
			t1  = now_sec();

			/*
			 * For H2D and bidir: verify that the DPU's local buffer
			 * received the host's data pattern (0x11) at the block
			 * written by seq=0 (H2D ops use even seqs; seq=0 is first).
			 *
			 * dma_offset(0, ..., false) gives the guaranteed first-written
			 * offset regardless of how many blocks exist.
			 */
			if (mode == PERF_DMA_H2D || mode == PERF_DMA_BIDIR) {
				size_t verify_off = dma_offset(0, bsz, cfg->dma_size, mode, false);

				ret |= check_pattern(local_mem + verify_off, bsz, 0x11, verify_off);
			}

			send_result(&cc_rt, mode, (uint64_t)niters * bsz, t1 - t0, ret == 0);
			if (ret != 0)
				had_error = true;

			comch_runtime_drain_and_free(&cc_rt);
		}
	}

	ret = had_error ? -1 : 0;
out:
	if (remote_mmap != NULL)
		doca_mmap_destroy(remote_mmap);
	if (local_mmap != NULL)
		doca_mmap_destroy(local_mmap);
	cc_destroy(&cc, peer);
	comch_runtime_cleanup(&cc_rt);
	dma_destroy(&dma);
	free(local_mem);
	return ret;
}

/* =========================================================
 * main
 * ========================================================= */

int
main(int argc, char **argv)
{
	struct perf_cfg cfg;

	if (parse_args(argc, argv, &cfg) < 0) {
		fprintf(stderr,
			"Usage: %s --role host|dpu --cc-dev <pci> --dma-dev <pci>\n"
			"          [--cc-rep <rep-pci>] [--server-name name]\n"
			"          [--dma-size bytes] [--block-size bytes] [--iters n]\n"
			"          [--sweep]\n", argv[0]);
		return EXIT_FAILURE;
	}

	(void)doca_log_backend_create_standard();
	return cfg.is_host ? run_host(&cfg) : run_dpu(&cfg);
}
