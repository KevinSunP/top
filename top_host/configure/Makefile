include ../build_common.mk

LIB := $(BUILD_DIR)/libtop_config_parser.a
OBJS := $(BUILD_DIR)/top_config_parser.o
TEST_BIN := $(BUILD_DIR)/test_top_config_parser

.PHONY: all test clean

all: $(LIB) $(TEST_BIN)

$(LIB): $(OBJS)
	@$(MKDIR_P) $(dir $@)
	$(AR) $(ARFLAGS) $@ $^

$(BUILD_DIR)/test_top_config_parser: test_top_config_parser.c $(LIB)
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -o $@ $< $(LIB) $(COMMON_LDLIBS)

$(BUILD_DIR)/%.o: %.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

test: $(TEST_BIN)
	./$(TEST_BIN)

clean:
	rm -f top_config_parser.o libtop_config_parser.a test_top_config_parser
	rm -rf $(BUILD_DIR)
