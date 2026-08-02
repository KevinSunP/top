include build_common.mk

BIN := $(BUILD_DIR)/top_host

COMMON_SRCS := \
	main.c \
	configure/top_config_parser.c \
	topology/topology.c \
	partitioner/partitioner.c \
	aggregator/aggregator_array.c \
	aggregator/hashmap_aggregator.c \
	aggregator/array_aggregator.c \
	aggregator/array_aggregator_shared.c \
	aggregator/atomic_cms.c \
	aggregator/kv_generator.c \
	sorter/sorter_array.c \
	sorter/timsort.c \
	block_counter/block_counter.c \
	mempool/mempool.c \
	log/log.c \
	statistics/statistics.c \
	rnet/rnet_stub.c

DOCA_SRCS := \
	lib_wrappers/cc_common.c \
	lib_wrappers/dma_common.c \
	lib_wrappers/doca_common.c \
	lib_wrappers/doca_core_common.c

SRCS := $(COMMON_SRCS)

ifeq ($(TOP_HOST_WITH_DOCA),1)
SRCS += $(DOCA_SRCS)
endif

OBJS := $(call build_srcs_to_objs,$(SRCS))

.PHONY: all clean compile-local objs tcp-local

all: $(BIN)

objs: $(OBJS)

$(BIN): $(OBJS)
	@$(MKDIR_P) $(dir $@)
	$(CC) -o $@ $(OBJS) \
		$(DOCA_LDLIBS) $(DPDK_LDLIBS) $(RDMA_LDLIBS) \
		$(COMMON_LDLIBS) $(BSD_LDLIBS)

$(BUILD_DIR)/%.o: %.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

compile-local:
	$(MAKE) -B TOP_LOCAL_LINK=0 TOP_HOST_WITH_DOCA=1 objs

tcp-local:
	$(MAKE) -B TOP_LOCAL_LINK=0 TOP_HOST_WITH_DOCA=0 all

clean:
	rm -rf $(BUILD_DIR)
