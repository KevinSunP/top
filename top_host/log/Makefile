include ../build_common.mk

LIB := $(BUILD_DIR)/libtop_log.a
OBJS := $(BUILD_DIR)/log.o

.PHONY: all test clean

all: $(LIB)

$(LIB): $(OBJS)
	@$(MKDIR_P) $(dir $@)
	$(AR) $(ARFLAGS) $@ $^

$(BUILD_DIR)/%.o: %.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

test: all
	@echo "log has no standalone test; built $(LIB)"

clean:
	rm -f log.o libtop_log.a
	rm -rf $(BUILD_DIR)
