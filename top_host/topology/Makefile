include ../build_common.mk

LIB := $(BUILD_DIR)/libtopology.a
OBJS := $(BUILD_DIR)/topology.o
TEST_BIN := $(BUILD_DIR)/test_topology
TEST_OBJS := $(BUILD_DIR)/test_topology.o

.PHONY: all test clean

all: $(LIB)

$(LIB): $(OBJS)
	@$(MKDIR_P) $(dir $@)
	$(AR) $(ARFLAGS) $@ $^

$(BUILD_DIR)/%.o: %.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

test: all
	$(MAKE) $(TEST_BIN)
	./$(TEST_BIN)

$(TEST_BIN): $(OBJS) $(TEST_OBJS)
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -o $@ $(OBJS) $(TEST_OBJS)

clean:
	rm -f topology.o libtopology.a
	rm -rf $(BUILD_DIR)
