include ../build_common.mk

LIB := $(BUILD_DIR)/libspill_forward.a
OBJS := $(BUILD_DIR)/spill_forward.o ../block_counter/build/block_counter.o
TEST_BIN := $(BUILD_DIR)/test_spill_forward

.PHONY: all test clean

all: $(LIB) $(TEST_BIN)

$(LIB): $(OBJS)
	@$(MKDIR_P) $(dir $@)
	$(AR) $(ARFLAGS) $@ $^

$(BUILD_DIR)/test_spill_forward: test_spill_forward.c $(LIB)
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -o $@ $< $(LIB) $(COMMON_LDLIBS)

$(BUILD_DIR)/%.o: %.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

../block_counter/build/block_counter.o:
	$(MAKE) -C ../block_counter build/block_counter.o

test: $(TEST_BIN)
	./$(TEST_BIN)

clean:
	rm -f spill_forward.o libspill_forward.a test_spill_forward
	rm -rf $(BUILD_DIR)
