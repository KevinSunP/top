include ../build_common.mk

LIB := $(BUILD_DIR)/libblock_counter.a
OBJS := $(BUILD_DIR)/block_counter.o
TEST_BIN := $(BUILD_DIR)/block_counter_mt_test

.PHONY: all test clean

all: $(LIB) $(TEST_BIN)

$(LIB): $(OBJS)
	@$(MKDIR_P) $(dir $@)
	$(AR) $(ARFLAGS) $@ $^

$(BUILD_DIR)/block_counter_mt_test: block_counter_mt_test.c $(LIB)
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -o $@ $< $(LIB) $(COMMON_LDLIBS)

$(BUILD_DIR)/%.o: %.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

block_counter.o: $(BUILD_DIR)/block_counter.o

test: $(TEST_BIN)
	./$(TEST_BIN)

clean:
	rm -f block_counter.o libblock_counter.a block_counter_mt_test
	rm -rf $(BUILD_DIR)
