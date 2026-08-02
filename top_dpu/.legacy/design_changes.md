# TOP Design Update Documentation

## Background
The original spark_dma_dpu_with_agent is a comprehensive system for offloading the data plane computation and communication of map-reduce shuffle process on NVIDIA DPUs. However, its code is far too complicated, and does not suit the updated DOCA API version.
Thus, refactor is needed for the code. I am currently building and testing each component in separate folders.
Finally, it should work just like the original spark_dma_dpu_with_agent, and appears the same interface and data structure as before, despite the slight changes in DOCA APIs and some message types.

top_config.h and msg.h are shared between host and DPU. They should not be changed at any situations.

The coding and naming style should keep the same in codebase. You should learn it.

## Significant Global Changes
These global changes from the original code are decisive and should be persisted at any situations.
(0) Shuffle id field remains in some structures (block metadata), but not for any data_buffer/aggregator/sorter. The reason is that we do not need to, nor do we have enough space to store all data and preserve all intermeidate structure for all shuffle rounds. As soon as a shuffle round is done, all structures should be discarded. 
(1) The previous code related to RNET is deprecated, along with all needed global structures(mempools, ring queues, etc.). A new RNET interface is implemented and tested in a new separate repository, which provides abstraction for mapper-reducer push or pull based communication. We opt for push-based communication.
(2) Previously, result blocks generated from mapper are routed to different locations: local or remote. For the local ones, we mark them as bypassed and return to host directly. This adds to complexity as they are treated separately and not aggregated. Also, they can be aggregated by local reducers, rather than bypassed. Therefore, we let the local blocks from the mappers to directly go to reducer aggregation queues. Note that, for all kinds of bypassed blocks, they should be returned to host as-is as before.