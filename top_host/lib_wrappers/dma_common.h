#ifndef __DMA_COMMON_H__
#define __DMA_COMMON_H__

#include <stdbool.h>
#include <stdint.h>

#include <doca_buf.h>
#include <doca_buf_inventory.h>
#include <doca_ctx.h>
#include <doca_dev.h>
#include <doca_dma.h>
#include <doca_mmap.h>
#include <doca_pe.h>

/* Max number of doca_buf in buffer inventory */
#define DMA_MAX_BUF_INV_ELEMENT 128

/* Number of DMA tasks for in-flight support */
#define DMA_NUM_TASKS 128

/* DOCA DMA state */
struct dma_state {
	struct doca_dev *dev;				/* DOCA device */
	struct doca_dma *dma_ctx;			/* DOCA DMA context */
	struct doca_buf_inventory *buf_inv;		/* DOCA buffer inventory */
	struct doca_pe *pe;				/* DOCA progress engine */
	struct doca_ctx *ctx;				/* DOCA context */
	void *active_grab;				/* Pointer to currently waiting grab state */
	size_t max_buf_size;				/* Max bytes per DMA task (hardware limit) */
};

typedef struct dma_state dma_state_t;

/* Submit a DMA memcpy task without waiting for completion.
 * Acquires buffers, allocates/init task, and submits once.
 *
 * @state [in]: DMA state
 * @src_addr [in]: Source address
 * @dst_addr [in]: Destination address
 * @length [in]: Number of bytes to copy
 * @src_mmap [in]: Source memory map
 * @dst_mmap [in]: Destination memory map
 * @user_data [in]: User data to be returned with completion
 * @return: DOCA_SUCCESS on successful submission, error otherwise
 */
doca_error_t dma_submit_task(dma_state_t *state, const void *src_addr, void *dst_addr,
			     size_t length, struct doca_mmap *src_mmap, struct doca_mmap *dst_mmap,
			     union doca_data user_data);

/* Poll DMA events until either one completion callback fires or the PE queue is drained.
 *
 * @state [in]: DMA state
 * @result [out]: Task result from the completed DMA task
 * @user_data [out]: User data that was passed to dma_submit_task
 * @return: DOCA_SUCCESS if a completion was available,
 *          DOCA_ERROR_AGAIN if no completion is ready after draining the queue
 */
doca_error_t dma_grab_completion(dma_state_t *state, doca_error_t *result,
				 union doca_data *user_data);

/* Create and init DMA state */
doca_error_t dma_init(dma_state_t *state);

/* Open DMA device by PCI address */
doca_error_t dma_open_device(dma_state_t *state, const char *dev_pci_addr);

/* Destroy DMA state and free resources */
doca_error_t dma_destroy(dma_state_t *state);

#endif  // __DMA_COMMON_H__
