# TOP design

This document record missing dexcriptions that explains how TOP works. The detailed explaination should be found in the code comments.

## Important assumptions that need further improvements

**One have to know the assumptions so that everything outside our current scople is not considered as an implementation goal.**

(1) TOP DPU program now only support 1 shuffle round and does not know when to stop, so stopping has to be manually done. It should support updating to a new shuffle round and then support mutiple shuffle. The sid in the current block metadata is now useless. 
(2) The result returning to the host can actually break the block size fashion all along before. The reason is mainly about sort. **The sorting result block should not have size limit boundaries, which can break the a bigger sorted block (larger than fixed block size limit) into several small sorted blocks and add redundant burden to Host reducer TimSort merge.** However, the current memory management system does not support this variable length mempool. We should implement that in the future.
(3) The NONE mode Host -> DPU flow to DPU -> DPU flow bid reassigning is a classical race issue. We currently do not know how to fix this issue. We simply disable this bid reassign and use the original bid from the host.

## Important changes from the original spark_dma_dpu_with_agent

(1) Although we only care about one shuffle currently, shuffle id field remains in some structures (block metadata), but not for any data_buffer/aggregator/sorter. The reason is that we do not need to, nor do we have enough space to **store all data and preserve all intermeidate structure for all shuffle rounds**. As soon as a shuffle round is done, all structures should be discarded. 
(2) The previous code related to the OLD RNET is deprecated, along with all needed global structures(mempools, ring queues, etc.). A new RNET interface is implemented and tested in a new separate repository under top_dpu, which provides abstraction for mapper-reducer push or pull based communication. **We opt for push-based communication in the implementation.**
(3) Previously, result blocks generated from mapper are routed to different locations: local or remote. For the local ones, we mark them as bypassed and return to host directly. This adds to complexity as they are treated separately and not aggregated. Also, they can be aggregated by local reducers, rather than bypassed. **Therefore, we let the local blocks from the mappers to directly go to reducer aggregation queues.** Note that, for all kinds of bypassed blocks, they should be returned to host as-is as before. Because of this, block states of BLOCK_LOCAL_AGGREGATE_DUMP and BLOCK_REMOTE_AGGREGATE_DUMP are merged into one BLOCK_RESULT.
(4) Block size is a key tuning factor and is written in top_dpu configuration and will be aligned to the Host module manually. MST_INIT has a deprecated max_write_task_size, we do not need it anymore. But as fore max_kv_per_block, it should be a easier handle for block boundaries, so we keep it temporarily.
(5) The old reducer sorter result placement is ugly. It intends to save a contigouous block to the wait memory region and return to host. We keep the block fashion here, and let the host to do the merge sort. However, this need improvement mentioned in the above section.

## Data Flow

There are three kinds of data flows with different granularity in the whole map-reduce shuffle process.

Each flow must maintain the bid sequence with block_counter. The block counter is paired: the sender keeps the block_counter_sender_t, and the receiver keeps the block_counter_recv_t. When the sender issued the last block, it should mark the block as FIN, so that the reducer counter knows that this sequence is the end. This whole design is for out-of-order arrival.

(1) Host -> DPU (mid, rid) granularity
The Host send partitioned blocks to DPU. Each mid to rid is a flow.

(2) DPU -> DPU (mid, rid) granularity
The mapper-side DPU send computed result/bypassed blocks to the reducer-side DPU. Note that the DPU can be the same (local reducer).

(3) DPU -> Host rid granularity
The reducer-side DPU merge the results from all of the mappers, and merge them into one result flow to the Host. Note that this is complicated because it involves merging several (2) flows into a unified (3) flow:
(a) It must have a block_counter_recv to track the receiving states from the mappers, so that it knows when
(b) There are two kinds of blocks: bypassed and result block. The bypassed blocks are simply forwarded to the reducer Host, but with the sequence changed (from sequence in (2) to sequence in (3)). The result blocks wait for READ aggregation, and then are dumped to this flow.

## Topology

TOP DPU program is provided a topology which indicates where the peers are. The goal is to let every DPU node know where the mappers and the reducers are in advance, so that they can know who they are and push data to the target node, rather that pulling data, as many previous systems will do.

The topology contains at least the following information:
(1) All the nodes and their executor ids(eid), with their (RDMA) IP addresses and what PCI device should it use for Comch and DMA.
(2) The mapping of the mappers/reducers to their node.
(3) Who is the current node, and all of its information needed for setup can be found in (1).

In this way, a node can know (1) how to initiate Comch and DMA with the current host, (2) if a block is local and does not need network transfer, and (3) where to push the block so that is arrives to the right reducer node DPU.

The TOP DPU program should parse the topology before a shuffle round started, so that it can know how to deal with the blocks.

## Initializing phase

The initializing phase should contain the following:
- (0) Every context variable or structure (pointers) should be set to 0. Avoid using any uninitialized memory.
- (1) DPDK EAL init. This should be done first for DPDK programs. We are programming in a DPDK+DOCA style.
- (2) Register signal handler, so that we can catch SIGTERM at any time, including all of the following initialization phase.
-(3) Parse the config and store the entries into context. Judge if the configuration is valid. For example, if the lcore available is less than configured, the configuration is invalid and the program should exit immediately.
- (4) Register DOCA log backend, for starting to log from all initialization phases.
- (5) DPDK init. We use DPDK for DPU control plane, including fixed-length task object mempool and inter-thread communication rings.
    - Mempools, for fast object get/put.
    - Rings, for task queueing. We should carefully analyze the dependency and initialize them according to producer/comsumer model to boost performance.
- (6) DOCA Comch and DMA init. We initialize them so that we can register DMA memory next.
- (7) Local memory init.
    - malloc local buffers and create related local mempools.
    - Create DOCA mmaps for local memory DMA.
    - Create batch message buffers.
- (8) Local control init.
    - Initialize locks.
    - Initialize block counters.
    - Initialize both mapper and reducer side aggregators/sorters/none, depending on the TOP working mode.
- (9) Connect to Host via Comch. That is, accept host Comch connection.
- (10) Create structures from MSG_INIT. This is because the information of remote DMA memory region has to come from exported DOCA mmaps.
    - Create DOCA mmaps for remote memory DMA.
    - Create remote mempools.
- (11) Start RNET. RNET should be ready after everything is ready and the whole reduer side pipeline can be working. It should refuse any peer data (since it is not started) before everything local is ready. This behaviour should be supported by RNET.
- (12) Launch the workers.

## Destroying phase

The destroy should follow the following principles:
- (1) Destroy DOCA mmaps before freeing the actual memory.
- (2) Destroy DOCA objects before destroying DPDK objects.
The typically way is to destroy things in the reverse order of initialize them. That will not involve any problems in most cases.

## Scheduler routine

### Main loop

The main loop keeps a timer to trigger some flush events. The timer is started before the loop.

The loop does the following:
- Check Comch messages.
- Check DMA task queue for submitting DMA tasks.
- Check DMA compeletion events.
- Check if any spilled block can be retrieved. A spill block can be retrieved when there is space in RNET send buffer. If so, a DMA task should be enqueued for retrieving the block.
- Check if MSG_WAIT_BATCH batched enough messages to send.
- Check if MSG_FREE batched enough messages to send.
- Check timer, and trigger flush for the events:
    - Flush MSG_WAIT_BATCH
    - Flush MSG_FREE (Optional, it can wait because the upper limit of pending free memory blocks is bounded by the flush threshold in the loop)

One strict principle of the scheduler is that **nothing keeps the scheduler wait**. The scheduler must not be blocked on any kind of event, even failures.
If anything fails because of resource limit (very likely in-flight DMA tasks reaches limit), just hold the next task and do other things in the loop. The reason is that the scheduler will keep freeing up resources when handling evnets, and then maybe those blocked tasks can be sumbitted. **Otherwise the deadlock is in the scheduler itself.**

### Comch message handling

The host message can be of two types:
- MSG_WRITE. The scheduler should unpack all of the WRITE tasks and enqueue them to DMA task queue for getting those blocks to the DPU.
- MSG_FREE. The scheduler should free the remote wait mempool memory.

### DMA event handling

The DMA completion event will return the dma_task_data_t structure tagged in user_data field of dma_task. Therefore, we know what kind of DMA operation is done, and decide what to do next.

- BLOCK_PARTITIONED. Partitioned block from host. A work task is generated for the block and enqueued into work task queue.
- BLOCK_RESULT. Result stored into remote wait buffer. Free the local wait buffer block, since data arrived at host safely.
- BLOCK_SPILLED_BACK. Enqueue block metadata into spill ring for FIFO future retrieve from host.
- BLOCK_SPILLED_RETRIEVE. Send this block via RNET immediately, since the dma_task_data_t should contain a reserved RNET send buffer block (local send buffer block).

## Worker logic: principle

**The three kinds of flows abstraction must be persisted. That means assigning/changing bids of blocks.**

**All DPU -> DPU flow blocks, whether local or remote, bypassed or normal, must go to read_aggr_ring for reducer worker process.** This is the key abstraction to make everything simple.

**Every flow must have at least one block. All of the worker logic should consider the situration of dealing with an empty block.** It is possible that a Host -> DPU flow might get nothing (a mapper have nothing for a reducer), and a DPU -> DPU flow does not have any result output (the aggregator is somehow empty), and a DPU -> Host flow has nothing to report. In these scenarios, the semantics is simple: **this kind of flow must have an empty payload block that is marked as FIN**. This FIN will still represent the end of flow and trigger the next hop decision. **In this way we unify the three kinds of flow semantics, regardless of whether the flow, or a block in the flow, is empty.**


## Worker logic: none

The none workers for mapper and reducer DPU are very simple. They just change block_metadata to fit the whole process (Host -> DPU, DPU -> DPU, DPU -> Host). It is the perfect method to check:
- if the three kinds of flows (Host -> DPU, DPU -> DPU, DPU -> Host), and their counters, are actually working.
- if RNET is working.
- if spill back is working.
Spill forward is not here since no bypassed data is here. **All data blocks in the DPU -> DPU flow should not be considered as bypassed, since bypassed is meaningless in this worker mode.**

The task is simply changing the bid of blocks and make them move on to the next hop. Thus, the partitioned blocks will arrive at the reducers with payloads exactly the same as after mapper partition. Nothing is changed for the key-value payload along the way.

In some map-reduce frameworks, they call this process "Exchange". No computation is involved in the shuffle, just data exchange (partitioning is necessary).

## Worker logic: reduce/distinct

The reduce/distinct worker has the most complex function of all workers, as it features the full design of TOP.

### Mapper-side logic

- (1) The worker poll a block from the work task queue. If there isn't any, skip this round.
- (2) The worker divide (logically) the block into two parts: compute and bypass, where compute / all = compute_ratio that is defined in TOP DPU configuration.
- (3) For the compute part, the worker will try to insert them into the aggregator in the aggregator_array (use reduce or distince method depending on the mode). However, some data might fail to insert. These data are stored back to the block with the bypass data.
- (4) Now the block contain the bypass part of data. It attempts to insert them into spill_forward buffer.
    - If the insertion succeeds, continue.
    - If the insertion fails with the spill_forward method returning a block of data, it means that the spill_forward buffer is full (we only allow 1 block for a (mid, rid)) and the spill path is blocked (by network congestion). The worker will try to insert the block to the aggregator again, **including the bypass data**.
    - If some data still remain in the block after the second round of aggregator insertion, that means these data **has to be spilled, because the aggregator could never absorb them**. The worker will call spill_forward again. This time with a "force" flag.
    - The spill_forward module has to absorb the data, so it triggers **spill-back**. It will spill-back the full block it currently hold to the Host, and then take the worker block.
- (5) Now the worker has finished dealing with the task in this round. But, it must check if the block it has just handled is **the last block handled of this flow**. This is simple: **when this happens, block_counter_recv_register should return 1 (only this time, only once)**. Note that **this last block handled in the flow is not necessarily the last block of the flow marked as FIN**.
    - The worker first flush the spill_forward buffer with a "force" flag, meaning that it might trigger spill-back.
    - The worker dump the aggregator into blocks, and send them to target DPU. During this process, these newly made result blocks may still face insufficient RNET send buffer (send path blocked). When it happens, spill-back is triggered immediately on these result blocks.

**Note that during this whole process, only the result blocks dumped from the aggregators are normal, other blocks MUST have come from the spill_forward buffer, and should be marked as bypassed!**

Also, for local blocks, the path is shorter. Bypassed and result blocks are directly inserted to read_aggr_ring as reduce tasks. **We assume that the host side DMA is always available and will not block the worker because of insufficient local/remote wait buffer.**

During this process, **the Host -> DPU flows turn into DPU -> DPU flows**.

### Reducer side logic

The reducer logic is simpler.

- (1) It polls from the read_aggr_ring for a task, skips if there is none.
- (2) If the block is a bypassed block from upper stream, it directly DMAs the block to the Host, and finish this round.
- (3) If the block is a normal result block, it inserts the block into the reduce aggregator.
- (4) It DMAs the remaining block to the host, marked as bypassed.
- (5) If it finished dealing with all blocks in a flow (from a mapper), it records it.
- (6) If it finished dealing with all flows (mappers), it dumps the aggregator result into blocks, and DMAs them to the Host.

During this process, **the DPU -> DPU flows turn into DPU -> Host flows**.

## Worker logic: sort

### Mapper side logic

The mapper side is basically quick sort.

- (1) The worker poll a block from the work task queue. If there isn't any, skip this round.
- (2) The worker divide (logically) the block into two parts: compute and bypass, where compute / all = compute_ratio that is defined in TOP DPU configuration.
- (3) For the compute part, the worker quick sort on it. After the sort, the block is split into two blocks. The sorted block is normal result block, and the unsorted bypassed block is marked as bypassed. **We keep a simple bid trasfer from Host -> DPU flow and DPU -> DPU flow: 2\*bid and 2\*bid + 1. This keeps the race between workers away from numbering bids.**
- (4) The worker try to send the blocks to the next hop. 
    - If it succeeds, continue.
    - If it fails to get a RNET send buffer block, it means that the network is congested. This triggers a second round of computation, which put the two blocks together by performing a quick sort on the unsorted bypass block and a merge sort on the two blocks. **Note that this means the bypass block is empty, but that is okay.**
    - If it still fails to get a RNET send buffer block, it triggers spill-back.
- (5) If it have a last block of a flow that is marked as FIN, it marks its last block as FIN. **This means for sort mode, we do not need a counter for Host -> DPU flow and DPU -> DPU flow.**

### Reducer side logic

The reducer side logic is basically TimSort.

- (1) It polls from the read_aggr_ring for a task, skips if there is none.
- (2) If the block is a bypassed block from upper stream, it directly DMAs the block to the Host, and finish this round.
- (3) If the block is a normal result block, it inserts the block into the reduce sorter.
- (4) If it finished dealing with all blocks in a flow (from a mapper), it records it.
- (5) If it finished dealing with all flows (mappers), it triggers TimSort, dumps the sorter result into blocks, and DMAs them to the Host.

In this scenario, the last TimSort result block is marked as FIN for this DPU -> Host flow, because the reducer tasks are dispatched by rid, and no further blocks can possibly arrive later than TimSort triggered.