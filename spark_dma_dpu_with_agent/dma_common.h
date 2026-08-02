#ifndef __DMA_COMMON_H__
#define __DMA_COMMON_H__

#include <doca_dma.h>
#include <doca_types.h>

/* Max workq depth is 1024 */
#define DMA_WORKQ_DEPTH 1024U

/* Buf inventory contains (2 * #max_dma_job) */
#define DMA_MAX_BUF_INV_ELEMENT (2U * DMA_WORKQ_DEPTH)

enum dma_direction {
	HOST_TO_DPU,
	DPU_TO_HOST
};

struct dma_state {
    struct doca_dev *dev;					/* DOCA device */
	struct doca_buf_inventory *buf_inv;			/* DOCA buffer inventory */
	struct doca_ctx *ctx;					/* DOCA context */
	struct doca_dma *dma_ctx;				/* DOCA DMA context */
	struct doca_workq *workq;				/* DOCA work queue */
};

struct dma_task_t {
	void *data;
	enum dma_direction direction;
	struct doca_mmap *src_mmap;
	struct doca_mmap *dst_mmap;
	void *src_addr;
	void *dst_addr;
	size_t size;
	struct doca_dma_job_memcpy *dma_job;
	struct doca_buf *src_buf;
	struct doca_buf *dst_buf;
};

struct dma_addr_and_size_t {
	void *addr;
	size_t size;
};

/* Create and Init state objects */
doca_error_t dma_init(struct dma_state *state);

doca_error_t dma_open_device(struct doca_dev **dev);

/* Submit task */
doca_error_t dma_submit_task(struct dma_state *state, struct dma_task_t *task);

/* Free task structure
	Keeps task->data untouched
	*/
void dma_free_task(struct dma_task_t *task);

/* Free DOCA bufs and job structure
	Keeps task valid
	*/
void dma_free_job(struct dma_task_t *task);

/* Destroy dma core objects */
doca_error_t dma_destroy_core_objects(struct dma_state *state);

#endif  // __DMA_COMMON_H__