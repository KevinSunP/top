include ../build_common.mk

LIB := $(BUILD_DIR)/libtop_init.a
OBJS := $(BUILD_DIR)/top_init.o

.PHONY: all test clean

all: $(LIB)

$(LIB): $(OBJS)
	@$(MKDIR_P) $(dir $@)
	$(AR) $(ARFLAGS) $@ $^

$(BUILD_DIR)/%.o: %.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

test: all
	@echo "initialize has no standalone test; built $(LIB)"

clean:
	rm -f top_init.o libtop_init.a
	rm -rf $(BUILD_DIR)
