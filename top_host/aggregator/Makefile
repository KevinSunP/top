include ../build_common.mk

LOCAL_CPPFLAGS := $(TOP_CPPFLAGS) -I$(TOP_ROOT)/kv_pair -I$(TOP_ROOT)/log
BENCH_SUPPORT_SRCS := kv_generator.c ../log/log.c

MR_SUPPORT_SRCS := $(BENCH_SUPPORT_SRCS) ../block_counter/block_counter.c ../mempool/mempool.c
MR_CPPFLAGS := $(LOCAL_CPPFLAGS) -I$(TOP_ROOT)/block_counter -I$(TOP_ROOT)/mempool

SRCS := aggregator_array.c hashmap_aggregator.c array_aggregator.c \
	array_aggregator_shared.c atomic_cms.c
OBJS := $(call build_srcs_to_objs,$(SRCS))
LIB := $(BUILD_DIR)/libaggregator.a
TESTS := $(addprefix $(BUILD_DIR)/,test_aggregator_array benchmark benchmark_mt benchmark_sweep benchmark_sweep_mr)

.PHONY: all test clean

all: $(LIB) $(TESTS)

$(LIB): $(OBJS)
	@$(MKDIR_P) $(dir $@)
	$(AR) $(ARFLAGS) $@ $^

$(BUILD_DIR)/test_aggregator_array: test_aggregator_array.c $(LIB)
	@$(MKDIR_P) $(dir $@)
	$(CC) $(LOCAL_CPPFLAGS) $(TOP_CFLAGS) -o $@ $< $(LIB) $(COMMON_LDLIBS)

$(BUILD_DIR)/benchmark: benchmark.c $(LIB) $(BENCH_SUPPORT_SRCS)
	@$(MKDIR_P) $(dir $@)
	$(CC) $(LOCAL_CPPFLAGS) $(TOP_CFLAGS) -o $@ benchmark.c $(BENCH_SUPPORT_SRCS) $(LIB) $(COMMON_LDLIBS)

$(BUILD_DIR)/benchmark_mt: benchmark_mt.c $(LIB) $(BENCH_SUPPORT_SRCS)
	@$(MKDIR_P) $(dir $@)
	$(CC) $(LOCAL_CPPFLAGS) $(TOP_CFLAGS) -o $@ benchmark_mt.c $(BENCH_SUPPORT_SRCS) $(LIB) $(COMMON_LDLIBS)

$(BUILD_DIR)/benchmark_sweep: benchmark_sweep.c $(LIB) $(BENCH_SUPPORT_SRCS)
	@$(MKDIR_P) $(dir $@)
	$(CC) $(LOCAL_CPPFLAGS) $(TOP_CFLAGS) -o $@ benchmark_sweep.c $(BENCH_SUPPORT_SRCS) $(LIB) $(COMMON_LDLIBS)

$(BUILD_DIR)/benchmark_sweep_mr: benchmark_sweep_mr.c $(LIB) $(MR_SUPPORT_SRCS)
	@$(MKDIR_P) $(dir $@)
	$(CC) $(MR_CPPFLAGS) $(TOP_CFLAGS) -o $@ benchmark_sweep_mr.c $(MR_SUPPORT_SRCS) $(LIB) $(COMMON_LDLIBS)

$(BUILD_DIR)/%.o: %.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(LOCAL_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

test: $(BUILD_DIR)/test_aggregator_array
	./$(BUILD_DIR)/test_aggregator_array

clean:
	rm -f $(SRCS:.c=.o) libaggregator.a test_aggregator_array benchmark benchmark_mt benchmark_sweep benchmark_sweep_mr test_aggregator_array_asan
	rm -rf test_aggregator_array.dSYM test_aggregator_array_asan.dSYM
	rm -rf $(BUILD_DIR)
