include ../../build_common.mk

BIN := $(BUILD_DIR)/wrapper_device_discovery
OBJ := $(BUILD_DIR)/device_discovery.o

.PHONY: all test clean

all: $(BIN)

$(BUILD_DIR)/device_discovery.o: device_discovery.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

$(BIN): $(OBJ)
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -o $@ $(OBJ) \
		$(DOCA_LDLIBS) $(RDMA_LDLIBS) $(BSD_LDLIBS) $(COMMON_LDLIBS) -lstdc++

test: all
	@echo "Run: ./$(BIN)"

clean:
	rm -f device_discovery.o wrapper_device_discovery
	rm -rf $(BUILD_DIR)
