TOP_ROOT := $(abspath $(dir $(lastword $(MAKEFILE_LIST))))
BUILD_DIR ?= build
MKDIR_P ?= mkdir -p

build_srcs_to_objs = $(addprefix $(BUILD_DIR)/,$(patsubst %.c,%.o,$(1)))

CC ?= gcc
AR ?= ar
ARFLAGS ?= rcs
PKG_CONFIG ?= pkg-config
TARGET_ARCH ?= $(shell uname -m)
TARGET_DPDK_PKGCONFIG ?= /opt/mellanox/dpdk/lib/$(TARGET_ARCH)-linux-gnu/pkgconfig
TARGET_PKG_CONFIG = PKG_CONFIG_PATH=$(TARGET_DPDK_PKGCONFIG):$$PKG_CONFIG_PATH $(PKG_CONFIG)
DPDK_PKG ?= $(shell if $(TARGET_PKG_CONFIG) --exists libdpdk; then printf '%s' libdpdk; elif $(TARGET_PKG_CONFIG) --exists dpdk; then printf '%s' dpdk; fi)

WARN_CFLAGS ?= -Wall -Wextra
OPT_CFLAGS ?= -g -O2
COMMON_LDLIBS ?= -pthread -lm

TOP_LOCAL_BUILD ?= 1
TOP_LOCAL_VENDOR_ROOT ?= /home/ksun/Desktop/code/.lib
TOP_LOCAL_DOCA_ROOT ?= $(TOP_LOCAL_VENDOR_ROOT)/DOCA-2.9.4(LTS)
TOP_LOCAL_DPDK_ROOT ?= $(TOP_LOCAL_DOCA_ROOT)/dpdk
TOP_LOCAL_RDMA_ROOT ?= $(TOP_LOCAL_VENDOR_ROOT)/rdma-core
TOP_LOCAL_COMPAT_INCLUDE ?= $(TOP_ROOT)/local_compat/include
TOP_LOCAL_LINK ?= 1
TOP_HOST_WITH_DOCA ?= $(TOP_LOCAL_LINK)

ifeq ($(TOP_LOCAL_BUILD),1)
DOCA_LIBDIR := $(TOP_LOCAL_DOCA_ROOT)/doca/lib/x86_64-linux-gnu
DPDK_LIBDIR := $(TOP_LOCAL_DPDK_ROOT)/lib/x86_64-linux-gnu

TOP_CPPFLAGS ?= \
	-I$(TOP_ROOT) \
	-I$(TOP_ROOT)/kv_pair \
	-I$(TOP_ROOT)/log \
	-I'$(TOP_LOCAL_DOCA_ROOT)/doca/include' \
	-I'$(TOP_LOCAL_DPDK_ROOT)/include/dpdk' \
	-I'$(TOP_LOCAL_DPDK_ROOT)/include/x86_64-linux-gnu/dpdk' \
	-I$(TOP_LOCAL_RDMA_ROOT) \
	-I$(TOP_LOCAL_RDMA_ROOT)/kernel-headers \
	-I$(TOP_LOCAL_COMPAT_INCLUDE)

TOP_CFLAGS ?= -std=c11 -D_GNU_SOURCE $(OPT_CFLAGS) $(WARN_CFLAGS)

ifeq ($(TOP_LOCAL_LINK),1)
DOCA_LDLIBS ?= \
	-L'$(DOCA_LIBDIR)' -Wl,-rpath,'$(DOCA_LIBDIR)' \
	-Wl,-rpath-link,'$(DOCA_LIBDIR)' \
	-l:libdoca_dma.so.3.2.2023 \
	-l:libdoca_comch.so.3.2.2023 \
	-l:libdoca_common.so.3.2.2023

DPDK_LDLIBS ?= \
	-L'$(DPDK_LIBDIR)' -Wl,-rpath,'$(DPDK_LIBDIR)' \
	-l:librte_ethdev.so.23.0 \
	-l:librte_mbuf.so.23.0 \
	-l:librte_mempool.so.23.0 \
	-l:librte_ring.so.23.0 \
	-l:librte_eal.so.23.0 \
	-l:librte_telemetry.so.23.0 \
	-l:librte_kvargs.so.23.0

RDMA_LDLIBS ?= -libverbs
BSD_LDLIBS ?= -l:libbsd.so.0
else
DOCA_LDLIBS ?=
DPDK_LDLIBS ?=
RDMA_LDLIBS ?=
BSD_LDLIBS ?=
endif

TOP_CPPFLAGS += -DTOP_HOST_WITH_DOCA=$(TOP_HOST_WITH_DOCA)
else
TOP_HOST_WITH_DOCA ?= 1

TOP_CPPFLAGS ?= \
	-I$(TOP_ROOT) \
	-I$(TOP_ROOT)/kv_pair \
	-I$(TOP_ROOT)/log \
	$(shell $(TARGET_PKG_CONFIG) --cflags doca-common doca-comch doca-dma 2>/dev/null) \
	$(shell $(TARGET_PKG_CONFIG) --cflags $(DPDK_PKG) 2>/dev/null) \
	$(shell $(TARGET_PKG_CONFIG) --cflags libibverbs 2>/dev/null)
TOP_CFLAGS ?= -std=c11 -D_GNU_SOURCE $(OPT_CFLAGS) $(WARN_CFLAGS)

DOCA_LDLIBS ?= $(shell $(TARGET_PKG_CONFIG) --libs doca-common doca-comch doca-dma 2>/dev/null)
DPDK_LDLIBS ?= $(shell $(TARGET_PKG_CONFIG) --libs $(DPDK_PKG) 2>/dev/null)
RDMA_CFLAGS ?= $(shell $(TARGET_PKG_CONFIG) --cflags libibverbs 2>/dev/null)
RDMA_LDLIBS ?= $(shell $(TARGET_PKG_CONFIG) --libs libibverbs 2>/dev/null)
BSD_LDLIBS ?= $(shell $(TARGET_PKG_CONFIG) --libs libbsd 2>/dev/null)

TOP_CPPFLAGS += $(RDMA_CFLAGS)
TOP_CPPFLAGS += -DTOP_HOST_WITH_DOCA=$(TOP_HOST_WITH_DOCA)
endif
