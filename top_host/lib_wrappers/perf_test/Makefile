include ../../build_common.mk

BIN := $(BUILD_DIR)/wrapper_perf_test
OBJ := $(BUILD_DIR)/wrapper_perf_test.o
WRAPPERS_LIB := ../build/libtop_wrappers.a
WRAPPERS_LIB_MAKEFLAGS := WITH_DPDK=0

.PHONY: all test clean

all: $(BIN)

$(BUILD_DIR)/wrapper_perf_test.o: wrapper_perf_test.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

$(WRAPPERS_LIB):
	$(MAKE) -C .. $(WRAPPERS_LIB_MAKEFLAGS) build/libtop_wrappers.a

$(BIN): $(OBJ) $(WRAPPERS_LIB)
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -o $@ $(OBJ) $(WRAPPERS_LIB) \
		$(DOCA_LDLIBS) $(RDMA_LDLIBS) $(BSD_LDLIBS) $(COMMON_LDLIBS) -lstdc++

wrapper_perf_test.o: $(OBJ)

test: all
	@echo "Run on DPU:  ./$(BIN) --role dpu --cc-dev <pci> --cc-rep <rep-pci> --dma-dev <pci>"
	@echo "Run on host: ./$(BIN) --role host --cc-dev <pci> --dma-dev <pci>"

clean:
	rm -f wrapper_perf_test.o wrapper_perf_test
	rm -rf $(BUILD_DIR)
