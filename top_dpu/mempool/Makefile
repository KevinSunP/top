include ../build_common.mk

LIB := $(BUILD_DIR)/libmempool.a
OBJS := $(BUILD_DIR)/mempool.o
TEST_BIN := $(BUILD_DIR)/test_mempool_mt

.PHONY: all test clean

all: $(LIB) $(TEST_BIN)

$(LIB): $(OBJS)
	@$(MKDIR_P) $(dir $@)
	$(AR) $(ARFLAGS) $@ $^

$(BUILD_DIR)/test_mempool_mt: test_mempool_mt.c $(LIB)
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -o $@ $< $(LIB) $(COMMON_LDLIBS)

$(BUILD_DIR)/%.o: %.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

mempool.o: $(BUILD_DIR)/mempool.o

test: $(TEST_BIN)
	./$(TEST_BIN)

clean:
	rm -f mempool.o libmempool.a test_mempool_mt
	rm -rf $(BUILD_DIR)
