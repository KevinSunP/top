include build_common.mk

BIN := $(BUILD_DIR)/top_dpu

MAIN_SRCS := \
	main.c \
	analysis/analysis.c \
	configure/top_config_parser.c \
	initialize/top_init.c \
	scheduler/top_scheduler.c \
	worker/worker_bypass.c \
	worker/worker_reduce_distinct.c \
	worker/worker_sort.c \
	spill_back/spill_back.c \
	spill_forward/spill_forward.c \
	aggregator/aggregator_array.c \
	aggregator/hashmap_aggregator.c \
	aggregator/array_aggregator.c \
	aggregator/array_aggregator_shared.c \
	aggregator/atomic_cms.c \
	sorter/sorter_array.c \
	sorter/timsort.c \
	block_counter/block_counter.c \
	mempool/mempool.c \
	topology/topology.c \
	lib_wrappers/cc_common.c \
	lib_wrappers/dma_common.c \
	lib_wrappers/doca_common.c \
	lib_wrappers/doca_core_common.c \
	lib_wrappers/dpdk_common.c \
	log/log.c

MAIN_OBJS := $(call build_srcs_to_objs,$(MAIN_SRCS))
RNET_LIB := rnet/build/librnet.a

MODULE_DIRS := analysis configure block_counter mempool aggregator sorter rnet \
	spill_forward spill_back topology lib_wrappers initialize scheduler worker log

.PHONY: all modules test compile-local compile-debug clean module-clean top_dpu

all: $(BIN)

top_dpu: $(BIN)

modules:
	@for d in $(MODULE_DIRS); do $(MAKE) -C $$d all || exit $$?; done

test:
	@for d in $(MODULE_DIRS); do $(MAKE) -C $$d test || exit $$?; done

compile-local:
	$(MAKE) -B TOP_LOCAL_BUILD=1 TOP_LOCAL_LINK=0 $(MAIN_OBJS)
	$(MAKE) -B TOP_LOCAL_BUILD=1 TOP_LOCAL_LINK=0 -C rnet build/librnet.a
	$(MAKE) -B TOP_LOCAL_BUILD=1 TOP_LOCAL_LINK=0 -C lib_wrappers/perf_test build/wrapper_perf_test.o

compile-debug: compile-local

$(BIN): $(MAIN_OBJS) $(RNET_LIB)
	@$(MKDIR_P) $(dir $@)
	$(CC) -o $@ $(MAIN_OBJS) $(RNET_LIB) \
		$(DOCA_LDLIBS) $(DPDK_LDLIBS) $(RDMA_LDLIBS) \
		$(COMMON_LDLIBS) $(BSD_LDLIBS)

$(RNET_LIB):
	$(MAKE) -C rnet build/librnet.a

$(BUILD_DIR)/%.o: %.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

clean: module-clean
	rm -f main.o top_dpu
	rm -rf $(BUILD_DIR)

module-clean:
	@for d in $(MODULE_DIRS); do $(MAKE) -C $$d clean || exit $$?; done
