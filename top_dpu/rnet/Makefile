# Makefile for RNET Push-based RDMA Shuffle Communication Library
#
# Prerequisites (Linux):
#   - rdma-core / libibverbs-dev
#   - gcc, ar, make
#
# Build:
#   make                  # build librnet.a, rnet_mr_test, dump_gid
#   make clean            # remove build artifacts
#
# Test (requires RDMA device on two nodes):
#   Node A: ./build/rnet_mr_test <A_IP> <port> <B_IP> <port> <dev> M N K block_sz
#   Node B: ./build/rnet_mr_test <B_IP> <port> <A_IP> <port> <dev> M N K block_sz

include ../build_common.mk

# Compiler flags
CFLAGS  = $(TOP_CPPFLAGS) \
           $(TOP_CFLAGS) \
           -Wall -Wextra \
           -Wmissing-prototypes \
           -Wstrict-prototypes

# Link flags
LDFLAGS = $(RDMA_LDLIBS) -lpthread

CFLAGS += $(RDMA_CFLAGS)

# Library sources
LIB_SRCS = rnet_buf.c \
           rnet_rdma.c \
           rnet_oob.c \
           rnet.c

LIB_OBJS = $(call build_srcs_to_objs,$(LIB_SRCS))

# Map-Reduce test
MR_SRC  = rnet_mr_test.c
MR_OBJ  = $(BUILD_DIR)/rnet_mr_test.o
MR_BIN  = $(BUILD_DIR)/rnet_mr_test

# GID table dump tool
DUMP_SRC = dump_gid.c
DUMP_OBJ = $(BUILD_DIR)/dump_gid.o
DUMP_BIN = $(BUILD_DIR)/dump_gid

# Mempool dependency (linked into librnet)
MEMPOOL_SRC = ../mempool/mempool.c
MEMPOOL_OBJ = ../mempool/build/mempool.o

# Library archive
LIB = $(BUILD_DIR)/librnet.a

.PHONY: all clean

all: $(LIB) $(MR_BIN) $(DUMP_BIN)

$(LIB): $(LIB_OBJS) $(MEMPOOL_OBJ)
	@$(MKDIR_P) $(dir $@)
	$(AR) $(ARFLAGS) $@ $^

$(MEMPOOL_OBJ): $(MEMPOOL_SRC)
	$(MAKE) -C ../mempool build/mempool.o

$(MR_BIN): $(MR_OBJ) $(LIB)
	@$(MKDIR_P) $(dir $@)
	$(CC) -o $@ $^ $(LDFLAGS)

$(DUMP_BIN): $(DUMP_OBJ)
	@$(MKDIR_P) $(dir $@)
	$(CC) -o $@ $^ $(LDFLAGS)

$(BUILD_DIR)/%.o: %.c rnet.h rnet_internal.h
	@$(MKDIR_P) $(dir $@)
	$(CC) $(CFLAGS) -c -o $@ $<

librnet.a: $(LIB)

clean:
	rm -rf $(BUILD_DIR)
