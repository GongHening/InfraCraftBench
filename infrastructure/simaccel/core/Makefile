# SimAccel device core. Build only; benchmark-facing self-tests are part of the library.
CC      ?= gcc
AR      ?= ar
BUILD   ?= build
SAN     ?=

ARCH    ?= x86-64-v3
NUM_FLAGS := -O2 -march=$(ARCH) -ffp-contract=off -fno-fast-math
WARN      := -Wall -Wextra -pedantic -Wshadow -Wno-unused-parameter
ifeq ($(SAN),1)
  BUILD   := build/asan
  SANFLAGS := -fsanitize=address,undefined -fno-sanitize-recover=undefined -fno-omit-frame-pointer -g
else
  SANFLAGS :=
endif
CFLAGS    := -std=c11 $(NUM_FLAGS) $(WARN) -fvisibility=hidden -fPIC -pthread -D_POSIX_C_SOURCE=200809L \
             -Iinclude $(SANFLAGS) $(EXTRA_CFLAGS)
LDFLAGS   := -pthread $(SANFLAGS)

SRCS := src/sac_pow.c src/sac_hash.c src/sac_vocab.c src/sac_latency.c src/sac_device.c src/sac_step.c \
        src/sac_selftest.c
OBJS := $(patsubst src/%.c,$(BUILD)/%.o,$(SRCS))
HDRS := include/simaccel_core.h src/sac_internal.h src/sac_device_impl.h

all: $(BUILD)/libsimaccel_core.a $(BUILD)/libsimaccel_core.so

$(BUILD)/%.o: src/%.c $(HDRS) | $(BUILD)
	$(CC) $(CFLAGS) -c -o $@ $<

$(BUILD)/libsimaccel_core.a: $(OBJS)
	rm -f $@ && $(AR) rcsD $@ $(OBJS)

$(BUILD)/libsimaccel_core.so: $(OBJS)
	$(CC) -shared $(LDFLAGS) -Wl,-soname,libsimaccel_core.so.0 -Wl,--no-undefined -o $@ $(OBJS)

$(BUILD):
	mkdir -p $(BUILD)

.PHONY: all
