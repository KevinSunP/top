Below is a full implementation-oriented design description for **RNET**, assuming the agreed design:

```text
RNET is a push-based RDMA shuffle communication library.

Data path:
    RDMA_WRITE_WITH_IMM

Control path:
    TCP/OOB for bootstrap
    RDMA SEND/RECV for credit return and lightweight runtime control

Connection model:
    one directed QP per ordered node pair: src -> dst
```

---

# RNET Design and Implementation Plan

## 0. Core design goal

RNET provides push-based shuffle communication for MapReduce-style frameworks. A mapper submits a data block to RNET, and RNET pushes the block into the destination reducer node using RDMA.

The sender does not ask the receiver to allocate a buffer for each block. Instead, the receiver pre-registers a fixed-size receive-slot ring and grants write credits to the sender. The sender may write only into remote slots for which it owns valid credits.

The receiver is notified of block arrival through `RDMA_WRITE_WITH_IMM`. The immediate value identifies the remote slot that has been written. The block itself contains metadata such as `sid`, `mid`, `rid`, `bid`, payload size, and flags.

The hot path should therefore be:

```text
Sender consumes remote slot credit
Sender RDMA_WRITE_WITH_IMM(metadata + payload, imm = slot_id)
Receiver gets WRITE_WITH_IMM completion
Receiver reads metadata from slot
Receiver invokes receive callback
Receiver returns slot credit to sender
```

---

# 1. RNET states and configurations

## 1.1 RNET runtime state

Each RNET process has one global runtime instance.

The runtime should maintain the following high-level states:

| State           | Meaning                                                                                                                                                |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `UNINITIALIZED` | RNET object exists but RDMA resources, memory pools, and callbacks are not ready.                                                                      |
| `INITIALIZED`   | Configuration is loaded, local RDMA device is opened, memory pools are registered, and callback functions are installed. Threads have not started yet. |
| `STARTING`      | Internal threads are being created, QPs may begin connecting, and the OOB listener is becoming active.                                                 |
| `RUNNING`       | RNET accepts push submissions and progresses RDMA communication.                                                                                       |
| `DRAINING`      | RNET stops accepting new push tasks but continues existing tasks until completion or timeout.                                                          |
| `STOPPING`      | RNET is tearing down QPs, deregistering memory, and stopping internal threads.                                                                         |
| `STOPPED`       | All resources are released.                                                                                                                            |
| `ERROR`         | A fatal runtime-level error occurred. Manual reset or full restart is required.                                                                        |

The normal lifecycle is:

```text
UNINITIALIZED
    -> INITIALIZED
    -> STARTING
    -> RUNNING
    -> DRAINING
    -> STOPPING
    -> STOPPED
```

---

## 1.2 Directed connection model

RNET uses one directed RDMA connection for each ordered source/destination pair.

For nodes `A` and `B`, there may be two independent QPs:

```text
QP(A -> B)
QP(B -> A)
```

The invariant is:

```text
For each ordered pair (src, dst), there is at most one active directed QP from src to dst.
Only src initiates the QP for direction src -> dst.
dst only accepts that directed QP.
```

This avoids the simultaneous-connection race. If `A` and `B` both start communication at the same time, they create different directed QPs:

```text
A creates QP(A -> B)
B creates QP(B -> A)
```

Both are valid. They are not duplicates.

---

## 1.3 Directed connection state

Each `peer_connection(src -> dst)` should maintain a connection state.

| State                 | Meaning                                                                              |
| --------------------- | ------------------------------------------------------------------------------------ |
| `DISCONNECTED`        | No valid QP exists for this direction.                                               |
| `CONNECTING`          | The source has started OOB connection setup and QP creation.                         |
| `ACCEPTING`           | The destination is handling an incoming directed connection.                         |
| `METADATA_EXCHANGING` | QP information, MR metadata, ring metadata, and initial credits are being exchanged. |
| `CONNECTED`           | The QP is ready. Data and control messages may be posted.                            |
| `DRAINING`            | No new data should be posted, but in-flight completions are still being handled.     |
| `ERROR`               | The QP or connection failed. In-flight tasks must be failed or retried.              |
| `RECONNECT_WAIT`      | RNET is waiting before attempting reconnect.                                         |
| `CLOSED`              | The connection has been intentionally closed and resources have been released.       |

Only one RNET thread should be allowed to perform the transition:

```text
DISCONNECTED -> CONNECTING
```

This prevents duplicate local connection creation for the same direction.

---

## 1.4 Buffer model

RNET uses fixed-size registered memory blocks.

There are two main buffer regions:

```text
local send pool
local receive-slot rings
```

### 1.4.1 Local send pool

The send pool is used by the local node when pushing blocks to remote peers.

Each send block should have states such as:

| State              | Meaning                                                               |
| ------------------ | --------------------------------------------------------------------- |
| `FREE`             | Available for allocation.                                             |
| `FILLING`          | RNET is copying user data and block metadata into it.                 |
| `QUEUED`           | The block is attached to a pending send task.                         |
| `IN_FLIGHT`        | An RDMA write has been posted and completion is pending.              |
| `CALLBACK_PENDING` | Local completion has occurred and the send callback/event is pending. |
| `RECLAIMING`       | RNET is finalizing callback/result handling.                          |
| `FREE`             | The block has been returned to the pool.                              |

The application does not own the RNET send buffer. The user-provided input buffer may be copied into the RNET send buffer during `rnet_push`.

---

### 1.4.2 Receive-slot ring

For each remote source peer, the local receiver exposes a registered fixed-size receive ring.

Conceptually:

```text
receive_ring[src]
    slot 0
    slot 1
    slot 2
    ...
    slot N-1
```

Each slot contains:

```text
block metadata
payload
optional padding/alignment
```

The receiver grants slot credits to the sender. A sender may write only into slots for which it has received credits.

The receive slot has two perspectives.

Receiver-side slot state:

| State                   | Meaning                                                                     |
| ----------------------- | --------------------------------------------------------------------------- |
| `FREE_LOCAL`            | Slot is locally free and may be granted to the sender.                      |
| `GRANTED_TO_SENDER`     | Sender has credit for this slot. Receiver must not reuse it.                |
| `WRITTEN`               | Sender has written data and receiver has observed the immediate completion. |
| `DELIVERING`            | A receive callback/event is using the slot.                                 |
| `CONSUMED`              | Callback has completed; the slot can be recycled.                           |
| `CREDIT_RETURN_PENDING` | Receiver is preparing to return the slot credit to sender.                  |
| `GRANTED_TO_SENDER`     | Credit has been returned; sender may use the slot again.                    |

Sender-side remote-slot state:

| State                    | Meaning                                                                    |
| ------------------------ | -------------------------------------------------------------------------- |
| `CREDIT_AVAILABLE`       | Sender may use this remote slot.                                           |
| `RESERVED`               | Slot has been selected for a send task but WR has not yet completed.       |
| `IN_FLIGHT`              | RDMA_WRITE_WITH_IMM has been posted.                                       |
| `AWAITING_CREDIT_RETURN` | Sender-side completion occurred, but the remote slot cannot be reused yet. |
| `CREDIT_AVAILABLE`       | Receiver returned the credit.                                              |

The sender must not infer remote slot availability from sender-side RDMA completion. Remote slot reuse is allowed only after explicit credit return.

---

## 1.5 Send task state

Each submitted block becomes a send task.

Suggested states:

| State                   | Meaning                                                               |
| ----------------------- | --------------------------------------------------------------------- |
| `SUBMITTED`             | User called the push API.                                             |
| `BUFFERED`              | RNET has copied metadata and payload into a registered send block.    |
| `QUEUED`                | Task is waiting in the per-peer send queue.                           |
| `BLOCKED_NO_CONNECTION` | Target QP is not connected.                                           |
| `BLOCKED_NO_CREDIT`     | No remote receive-slot credit is available.                           |
| `BLOCKED_SQ_FULL`       | QP send queue or in-flight limit is full.                             |
| `POSTED`                | RDMA_WRITE_WITH_IMM has been posted.                                  |
| `COMPLETED_LOCAL`       | Sender-side completion succeeded. Local send buffer may be reclaimed. |
| `FAILED`                | Send failed and will not be retried.                                  |
| `RETRY_PENDING`         | Send failed but is eligible for retry after reconnect or backoff.     |
| `CANCELLED`             | Runtime shutdown or user cancellation removed the task.               |

The task should not be destroyed when the WR is posted. It should move from the pending queue to an in-flight table indexed by the WR identifier.

---

## 1.6 Available configurations

RNET should expose configuration parameters in the following categories.

### Identity and topology

| Configuration    | Meaning                                                   |
| ---------------- | --------------------------------------------------------- |
| `node_id`        | Stable unique ID for this RNET process.                   |
| `peer_list`      | Known peers and their OOB addresses.                      |
| `listen_address` | TCP/OOB listen address.                                   |
| `rdma_device`    | RDMA device name or selection policy.                     |
| `rdma_port`      | RDMA port to use.                                         |
| `gid_index`      | GID index if RoCE is used.                                |
| `numa_node`      | Preferred NUMA locality for buffers and progress threads. |

---

### Connection configuration

| Configuration               | Meaning                                                       |
| --------------------------- | ------------------------------------------------------------- |
| `connection_model`          | Directed QP per ordered node pair.                            |
| `qp_type`                   | Usually RC for reliable RDMA_WRITE_WITH_IMM.                  |
| `max_outstanding_wr_per_qp` | Maximum posted but incomplete WRs per QP.                     |
| `send_queue_depth`          | QP SQ depth.                                                  |
| `recv_queue_depth`          | QP RQ depth for immediate notifications and control messages. |
| `cq_depth`                  | Completion queue capacity.                                    |
| `retry_count`               | RDMA retry behavior.                                          |
| `rnr_retry_count`           | Receiver-not-ready retry behavior.                            |
| `path_mtu`                  | RDMA path MTU.                                                |
| `service_level`             | Optional QoS/SL setting.                                      |
| `traffic_class`             | Optional RoCE traffic class.                                  |
| `reconnect_policy`          | Whether and how to reconnect failed QPs.                      |

---

### Buffer configuration

| Configuration             | Meaning                                                   |
| ------------------------- | --------------------------------------------------------- |
| `block_size`              | Fixed maximum block size including metadata and payload.  |
| `send_pool_blocks`        | Number of local send blocks.                              |
| `recv_slots_per_peer`     | Number of exposed receive slots per source peer.          |
| `recv_slot_size`          | Size of each receive slot. Usually equal to `block_size`. |
| `alignment`               | Required alignment for slots and metadata.                |
| `metadata_format_version` | Version of the block metadata header.                     |
| `max_payload_size`        | Maximum payload size per block.                           |
| `allow_fragmentation`     | Whether blocks larger than one slot may be fragmented.    |

---

### Flow-control configuration

| Configuration                | Meaning                                                     |
| ---------------------------- | ----------------------------------------------------------- |
| `initial_credits`            | Number of receive slots initially granted to each sender.   |
| `credit_return_policy`       | Immediate, batched, threshold-based, or timer-based.        |
| `credit_batch_size`          | Number of slot credits returned per control message.        |
| `max_pending_tasks_per_peer` | Bound for each per-peer send queue.                         |
| `max_global_pending_tasks`   | Global bound across all peers.                              |
| `push_backpressure_mode`     | Return error, block caller, or enqueue until bounded limit. |
| `scheduler_policy`           | Round-robin, weighted round-robin, or deficit round-robin.  |

---

### Completion and callback configuration

| Configuration              | Meaning                                                      |
| -------------------------- | ------------------------------------------------------------ |
| `polling_mode`             | Busy polling, event-driven, or hybrid.                       |
| `completion_batch_size`    | Max CQEs processed per poll round.                           |
| `callback_mode`            | Direct callback, queued callback, or user-provided executor. |
| `max_callback_queue_depth` | Bound for pending callback events.                           |
| `callback_error_policy`    | What to do if user callback fails.                           |
| `send_callback_enabled`    | Whether sender completion callbacks are invoked.             |
| `recv_callback_enabled`    | Whether receiver callbacks are invoked.                      |

The recommended default is that the completion thread should not execute slow user callbacks directly. It should enqueue callback events to a callback dispatcher or framework-owned executor.

---

# 2. RNET threads and their jobs

A practical RNET implementation should have three mandatory progress components and one optional callback component.

## 2.1 OOB / connection manager thread

The OOB thread owns slow-path connection management.

Its responsibilities are:

```text
1. Listen for incoming TCP/OOB connection requests.
2. Accept directed connection requests from remote peers.
3. Initiate outgoing directed connections when local send queues need them.
4. Exchange QP parameters.
5. Exchange MR and receive-ring metadata.
6. Exchange protocol version and runtime configuration.
7. Install initial remote slot credits.
8. Transition connection states.
9. Detect connection setup failures.
10. Apply retry and exponential backoff.
11. Handle graceful connection teardown.
```

The OOB thread is not in the hot data path. It should not be involved in normal per-block transfer after the QP has been established and credits are available.

---

## 2.2 TX scheduler / send progress thread

The TX scheduler owns pending send queues and posting of RDMA operations.

Its responsibilities are:

```text
1. Maintain one logical send queue per destination peer.
2. Select peers according to the configured scheduling policy.
3. For each selected peer, check whether its directed QP is connected.
4. If no QP exists, request connection establishment from the OOB manager.
5. Check whether a remote slot credit is available.
6. Check whether local in-flight and QP SQ limits allow posting.
7. Select a remote slot.
8. Construct the RDMA_WRITE_WITH_IMM work request.
9. Use immediate data to encode the slot identifier.
10. Move the task from pending queue to in-flight table.
11. Post the write operation.
12. Handle immediate post failures.
```

The scheduler should not synchronously ask the receiver for a buffer. It should only send when a remote slot credit already exists.

If a task cannot progress, the scheduler records the reason and moves to another peer.

Common blocked reasons are:

```text
no connection
no remote credit
send queue full
in-flight limit reached
local resource pressure
```

---

## 2.3 Completion thread

The completion thread polls or waits on completion queues.

It handles both send-side and receive-side completions.

Its responsibilities are:

```text
1. Poll CQEs from all relevant CQs.
2. Decode sender-side RDMA_WRITE_WITH_IMM completions.
3. Decode receiver-side WRITE_WITH_IMM receive completions.
4. Decode SEND/RECV control-message completions.
5. Match send completions to in-flight tasks.
6. Reclaim local send buffers after successful local completion.
7. Generate sender callback events.
8. Generate receiver callback events.
9. Process received credit-return messages.
10. Repost receive WRs required for future WRITE_WITH_IMM notifications.
11. Detect failed, flushed, or error completions.
12. Move affected QPs and tasks into error or retry states.
```

The completion thread must be kept responsive. It should not perform long blocking operations.

For receive events, the completion thread should preferably enqueue a lightweight event containing:

```text
source peer
slot id
slot address
metadata pointer
payload pointer
payload length
connection epoch
```

Then callback execution can occur outside the CQ hot path.

---

## 2.4 Callback dispatcher / user execution context

This may be an internal RNET thread, a small RNET worker pool, or an application-provided executor.

Its responsibilities are:

```text
1. Execute send-completion callbacks.
2. Execute receive callbacks.
3. Ensure that RNET-owned buffers are not used after callback completion.
4. Return receive-slot credits only after receive callback completion.
5. Handle callback failures according to configured policy.
```

If RNET supports direct callbacks in the completion thread, it must document that callbacks must be short, non-blocking, and must not call back into RNET in unsafe ways.

The safer default is:

```text
Completion thread:
    produces callback events

Callback dispatcher:
    invokes user callbacks
```

---

# 3. Detailed workflow of a block transfer

This section describes the normal path for one block pushed from source node `S` to destination node `D`.

## 3.1 Runtime initialization

Before any transfer occurs:

```text
1. The application creates the RNET runtime.
2. RNET loads configuration.
3. RNET selects RDMA device, port, GID, and NUMA policy.
4. RNET creates protection domain, CQs, and other RDMA resources.
5. RNET allocates and registers the local send pool.
6. RNET allocates and registers receive-slot rings for expected peers.
7. RNET installs user callbacks or default no-op callbacks.
8. RNET creates internal thread state.
9. RNET enters INITIALIZED state.
10. RNET starts OOB, TX scheduler, and completion threads.
11. RNET enters RUNNING state.
```

No user push task should be accepted before the runtime reaches `RUNNING`.

---

## 3.2 Directed connection establishment

Suppose `S` wants to send to `D`.

The directed connection is:

```text
QP(S -> D)
```

The connection workflow is:

```text
1. A mapper on S submits or prepares to submit data for D.
2. RNET on S checks peer state for S -> D.
3. If no connected QP exists, S transitions the connection state from DISCONNECTED to CONNECTING.
4. The OOB manager on S opens a TCP/OOB connection to D.
5. S tells D that it wants to create the directed QP S -> D.
6. D accepts this as the passive endpoint for direction S -> D.
7. Both sides create the necessary QP resources.
8. S and D exchange QP connection parameters.
9. D provides receive-ring metadata for data from S:
       remote base address
       rkey
       slot size
       number of slots
       initial slot credits
10. Both sides move the QP to ready state.
11. S records D's remote receive-ring metadata.
12. S records the initial free remote slot credits.
13. The connection enters CONNECTED state.
```

For `QP(S -> D)`, only `S` initiates. `D` does not independently create another `S -> D` QP.

If `D` also wants to send data to `S`, that is a separate directed connection:

```text
QP(D -> S)
```

---

## 3.3 Push API submission

When a mapper has a block for reducer `rid` on destination node `D`, it calls the RNET push API.

The submission workflow is:

```text
1. The mapper provides:
       destination peer
       block metadata
       payload address
       payload length

2. RNET validates:
       runtime is RUNNING
       destination peer is known
       payload length <= max payload size
       metadata is valid
       queue limits are not exceeded

3. RNET allocates a local send block from the registered send pool.

4. If no send block is available:
       RNET applies the configured backpressure policy:
           return retryable error
           block until available
           or enqueue a descriptor without copying, if supported

5. RNET writes block metadata and payload into the send block.

6. RNET creates a send task.

7. RNET enqueues the task into the per-peer send queue for D.

8. The API returns according to configured semantics:
       success means RNET has accepted ownership of the copied block
       failure means the application still owns the data and may retry
```

After successful submission, the application must not assume the block has reached the destination. It only means RNET accepted the task.

---

## 3.4 TX scheduling

The TX scheduler continuously scans peer queues.

For destination `D`, the scheduler performs:

```text
1. Select the queue for D according to scheduling policy.

2. Inspect the head task.

3. Check connection state for QP(S -> D).

4. If the connection is not established:
       request connection establishment
       mark task as BLOCKED_NO_CONNECTION
       skip this peer for now

5. If the connection is connected, check whether remote slot credit is available.

6. If no credit is available:
       mark task as BLOCKED_NO_CREDIT
       skip this peer for now

7. Check QP SQ capacity and in-flight limit.

8. If no posting capacity is available:
       mark task as BLOCKED_SQ_FULL
       skip this peer for now

9. Reserve one remote slot credit.

10. Compute remote slot address from:
       remote base address
       slot id
       slot size

11. Prepare RDMA_WRITE_WITH_IMM:
       local buffer = RNET send block
       remote address = selected remote slot
       length = metadata length + payload length
       rkey = remote ring rkey
       immediate data = slot id

12. Move task from pending queue to in-flight table.

13. Post the RDMA write.

14. If posting succeeds:
       task state becomes POSTED

15. If posting fails immediately:
       remove task from in-flight table
       release or invalidate the reserved slot depending on failure point
       mark task as failed or retryable
       possibly move QP to ERROR
```

The scheduler must not free the send buffer after posting. It waits for sender-side completion.

---

## 3.5 Sender-side completion

When the RDMA write completes on `S`, the completion thread observes a send completion.

The sender-side completion workflow is:

```text
1. Completion thread polls a send CQE.

2. It uses the completion identifier to find the in-flight task.

3. If the CQE indicates success:
       mark task as COMPLETED_LOCAL
       remove task from in-flight table
       generate send-completion callback event
       release the local send block after callback policy allows

4. If the CQE indicates failure:
       mark task as FAILED or RETRY_PENDING
       remove task from in-flight table
       mark the connection as ERROR if needed
       generate failure callback event
       apply reconnect policy if configured
```

Important semantic rule:

```text
Sender-side completion means the local RDMA operation completed.
It does not mean the receiver callback has run.
It does not mean the remote slot is reusable by the sender.
```

The remote slot becomes reusable only after the receiver returns the credit.

---

## 3.6 Receiver-side WRITE_WITH_IMM notification

On destination `D`, the receiver has preposted receive WRs for immediate notifications.

When `S` performs `RDMA_WRITE_WITH_IMM`, `D` receives a completion indicating that a remote write with immediate data has arrived.

The receiver-side workflow is:

```text
1. Completion thread on D polls a receive CQE.

2. It identifies the completion as RDMA_WRITE_WITH_IMM notification.

3. It extracts immediate data.

4. The immediate data is interpreted as slot id.

5. D computes the local slot address:
       receive ring base for source S
       plus slot id * slot size

6. D reads block metadata from the slot.

7. D validates metadata:
       protocol version or magic if present
       payload size <= slot capacity
       sid/mid/rid/bid fields are valid
       flags are meaningful
       sequence number or epoch is valid, if configured

8. D identifies the payload location inside the same slot.

9. D creates a receive event:
       source peer
       slot id
       metadata
       payload pointer
       payload size

10. D enqueues the receive event to callback dispatcher.

11. D reposts a receive WR so future WRITE_WITH_IMM notifications can be received.
```

The receiver should not return the slot credit yet. The slot is still owned by the receive event and callback.

---

## 3.7 Receiver callback and slot recycling

The receiver callback is invoked after the receive event is dispatched.

The workflow is:

```text
1. Callback dispatcher invokes the user receive callback.

2. The callback receives metadata and payload information.

3. The callback may copy the payload to heap memory, parse it, or hand it to the framework.

4. RNET remains the owner of the receive slot.

5. The application must not retain the RNET slot pointer after the callback returns unless a special zero-copy ownership protocol exists.

6. When the callback returns, RNET marks the slot as consumed.

7. RNET prepares a credit-return message for the sender.

8. The slot id is returned to S using the configured credit-return protocol.

9. After the credit is sent or logically committed for sending, D considers the slot granted back to S.
```

Credit return may be immediate or batched.

For batched credit return:

```text
D accumulates several consumed slot ids
D sends one CREDIT_BATCH message to S
S restores those slot ids to its free remote-credit pool
```

---

## 3.8 Sender receives returned credit

The sender `S` receives a credit-return control message from `D`.

The workflow is:

```text
1. Completion thread on S receives a control message.

2. It identifies the message as CREDIT or CREDIT_BATCH.

3. It validates:
       source peer
       connection epoch
       slot id range
       duplicate credit return, if tracked

4. It marks the corresponding remote slots as CREDIT_AVAILABLE.

5. It wakes or notifies the TX scheduler if tasks are blocked on credit.

6. Future send tasks may use those slots.
```

This is the point at which the sender may reuse the remote receive slot.

---

# 4. Protocols required by RNET

RNET needs several internal protocols. Some are slow-path protocols over TCP/OOB, while others are RDMA control protocols over SEND/RECV.

---

## 4.1 OOB bootstrap protocol

Purpose:

```text
Create and initialize directed RDMA QPs.
```

Transport:

```text
TCP or another reliable OOB channel.
```

Used for:

```text
1. Peer identity exchange.
2. Protocol version negotiation.
3. Directed connection request.
4. QP parameter exchange.
5. MR metadata exchange.
6. Receive-ring metadata exchange.
7. Initial credit exchange.
8. Connection epoch assignment.
9. Error reporting during setup.
```

The bootstrap protocol should identify each connection by:

```text
source node id
destination node id
direction
connection epoch
protocol version
```

The epoch is useful for detecting stale completions or stale control messages after reconnect.

---

## 4.2 Directed QP ownership protocol

Purpose:

```text
Avoid duplicate QPs and simultaneous-connection races.
```

Rule:

```text
For directed QP(src -> dst), only src initiates.
dst only accepts.
```

If a duplicate request for the same directed connection appears, the receiver should compare connection epoch and current state.

Possible policy:

```text
If existing connection is CONNECTED:
    reject duplicate

If existing connection is CONNECTING or ACCEPTING:
    reject or merge according to implementation simplicity

If existing connection is ERROR or CLOSED:
    accept only if epoch is newer
```

This protocol is local and OOB-level. It does not belong to the data path.

---

## 4.3 Receive-ring advertisement protocol

Purpose:

```text
Tell the sender where it may write data.
```

Provided by receiver `D` to sender `S` during bootstrap for `QP(S -> D)`.

The receiver advertises:

```text
receive ring base address
rkey
slot size
number of slots
initial available slot ids or initial credit count
metadata format version
maximum payload size
```

The sender records this information in peer state.

The sender must never write outside the advertised ring region.

---

## 4.4 Credit protocol

Purpose:

```text
Provide flow control and safe remote-slot reuse.
```

There are two credit phases.

### Initial credit grant

During connection setup, the receiver grants initial credits:

```text
D -> S:
    slots available for S to write
```

This may be represented as:

```text
credit count
```

if slots are assigned sequentially, or:

```text
explicit slot id list
```

if arbitrary slot allocation is used.

---

### Runtime credit return

After receiver callback completion, `D` returns consumed slots to `S`.

Recommended transport:

```text
RDMA SEND on the reverse directed QP, QP(D -> S)
```

Credit return message types:

```text
CREDIT
CREDIT_BATCH
```

The sender restores those slot ids to its remote-credit pool.

Credit return should include enough information to reject stale or invalid credits:

```text
source node
destination node
connection epoch
slot id or slot id list
optional sequence number
```

---

## 4.5 Data transfer protocol

Purpose:

```text
Transfer one shuffle block from S to D.
```

Transport:

```text
RDMA_WRITE_WITH_IMM on QP(S -> D)
```

Sender behavior:

```text
1. Consume one remote slot credit.
2. Write metadata and payload into the selected remote slot.
3. Use immediate data to identify the slot.
4. Track the operation in the in-flight table.
```

Receiver behavior:

```text
1. Receive WRITE_WITH_IMM completion.
2. Extract slot id from immediate data.
3. Locate the receive slot.
4. Read block metadata.
5. Dispatch receive event.
6. Return credit after callback completion.
```

The immediate value should be treated as a transport token, not as full application metadata.

Recommended immediate value:

```text
slot id
```

The block metadata inside the slot identifies the shuffle block.

---

## 4.6 Block metadata protocol

Purpose:

```text
Allow the receiver to identify and validate the received block without extra per-block control messages.
```

The block metadata should include:

```text
shuffle or stage id
mapper id
reducer id
block id
payload size
number of key-value pairs
state or block type
flags
optional sequence number
optional protocol version or magic field
optional header length
```

Implementation guideline:

```text
Use fixed-width integer fields.
Avoid ABI-dependent fields such as raw int, size_t, or compiler-specific enum layout in protocol-visible metadata.
Define byte order and alignment.
Keep the metadata versioned.
```

The metadata is part of the written data block and is transferred by the same RDMA_WRITE_WITH_IMM operation as the payload.

---

## 4.7 Receive notification protocol

Purpose:

```text
Notify receiver CPU that a remote write has completed.
```

Mechanism:

```text
RDMA_WRITE_WITH_IMM produces a receive completion on the receiver.
```

Requirements:

```text
1. Receiver must keep enough receive WRs posted.
2. Completion thread must repost receive WRs after consuming completions.
3. If receive WRs are exhausted, sender may encounter receiver-not-ready behavior.
```

The receive notification completion tells the receiver:

```text
a write with immediate arrived
the immediate value
the source QP
the completion status
```

The receiver then uses the immediate value to locate the block slot.

---

## 4.8 Send completion protocol

Purpose:

```text
Tell local sender runtime when it may reclaim local send resources.
```

Mechanism:

```text
Sender-side CQE for RDMA_WRITE_WITH_IMM.
```

On successful sender completion:

```text
local send buffer may be reclaimed
send callback may be invoked
task may be removed from in-flight table
```

On failed sender completion:

```text
task is failed or retried
QP may enter ERROR
connection recovery may start
```

Sender completion must not be interpreted as receiver callback completion.

---

## 4.9 End-of-stream protocol

MapReduce shuffle usually needs a way to tell a reducer that one mapper has no more blocks to send.

This can be represented as a normal RNET block with metadata flag:

```text
END_OF_MAP
END_OF_PARTITION
END_OF_SHUFFLE
```

The block may have zero payload.

Because the metadata is inside the block, no separate control message is required for normal end-of-stream signaling.

The receiver callback interprets the flag and updates framework-level shuffle state.

---

## 4.10 Error and recovery protocol

RNET should define behavior for the following failures:

```text
OOB connection failure
QP setup failure
RDMA post failure
send completion error
receive completion error
QP error state
peer process crash
credit loss or inconsistency
callback failure
runtime shutdown while tasks are pending
```

At minimum, RNET should support:

```text
1. Mark connection as ERROR.
2. Stop posting new WRs to that QP.
3. Fail all in-flight tasks or mark them retryable.
4. Notify user callbacks of failure.
5. Release local resources safely.
6. Reconnect using a new connection epoch if policy allows.
7. Reject stale completions or stale credits from old epochs.
```

For shuffle systems, retry semantics should be explicit. A failed block may be:

```text
reported to the framework for task-level retry
retried by RNET after reconnect
cancelled during shutdown
```

The first implementation can choose the simplest robust policy:

```text
RNET reports failed sends to the framework.
The framework decides whether to retry the mapper/reducer task.
```

---

# 5. Recommended final RNET behavior

The final RNET implementation should obey these principles.

## 5.1 No per-block remote allocation

Do not do this in the data path:

```text
sender asks receiver for buffer
receiver allocates buffer
receiver replies with remote address
sender writes
sender sends separate done message
```

Instead:

```text
receiver pre-registers receive ring
receiver grants credits
sender writes into credited slots
WRITE_WITH_IMM notifies receiver
receiver returns credit after consumption
```

---

## 5.2 No separate per-block “write done” message

The receiver notification is provided by `RDMA_WRITE_WITH_IMM`.

The immediate value should identify the written slot.

The block metadata inside the slot should identify the shuffle block.

---

## 5.3 Clear ownership rules

Sender-side local send buffer:

```text
owned by RNET after successful push submission
reclaimed after sender-side completion and send callback handling
```

Receiver-side slot:

```text
owned by receiver RNET
temporarily granted to sender through credit
not reusable until receiver callback has completed and credit is returned
```

Application callback:

```text
may inspect or copy RNET buffer during callback
must not retain RNET buffer after callback returns
unless a separate zero-copy ownership protocol is added
```

---

## 5.4 Clear completion semantics

RNET should expose three different semantic events:

```text
push accepted:
    RNET copied or accepted the user's block for sending

send completed:
    local RDMA write completed successfully or failed

receive delivered:
    receiver observed the block and invoked receive callback
```

These are different events and should not be conflated.

---

## 5.5 Bounded queues and backpressure

RNET must bound:

```text
send pool usage
per-peer pending queue length
global pending queue length
in-flight WR count
remote slot credits
callback event queue length
```

If resources are unavailable, RNET should apply a configured backpressure policy:

```text
return retryable error
block caller
or enqueue only up to a bounded limit
```

Unbounded queueing should be avoided.

---

# 6. Compact end-to-end summary

The intended RNET block transfer is:

```text
Initialization:
    allocate and register send pool
    allocate and register receive rings
    start OOB, TX, completion, and callback progress components

Connection:
    S initiates directed QP S -> D
    D accepts
    D advertises receive ring metadata and initial credits
    S stores remote base, rkey, slot size, and free slot ids

Submission:
    mapper gives RNET metadata and payload
    RNET copies them into a registered send block
    RNET enqueues a send task to D

Scheduling:
    TX scheduler waits for connected QP and remote slot credit
    TX scheduler reserves a slot
    TX scheduler posts RDMA_WRITE_WITH_IMM
    immediate value = slot id

Sender completion:
    completion thread receives send CQE
    RNET reclaims local send block
    RNET fires send callback/event

Receiver notification:
    completion thread receives WRITE_WITH_IMM CQE
    RNET extracts slot id
    RNET reads metadata from slot
    RNET dispatches receive callback/event

Receiver consumption:
    user callback processes or copies payload
    callback returns
    RNET marks slot reusable
    RNET returns slot credit to sender

Credit return:
    sender receives CREDIT or CREDIT_BATCH
    sender marks remote slots available
    blocked send tasks may resume
```

This design keeps the RNET hot path simple:

```text
one remote slot credit
one RDMA_WRITE_WITH_IMM
one receiver completion
one callback
one returned credit
```

That is the core implementation guideline for RNET.
