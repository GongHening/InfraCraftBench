# SimAccel oracle runtime, with the device core in x86-64-v3 and v2 variants.
CC      ?= gcc
PY      ?= python3
BUILD   ?= build
LIBNAME ?= libsimaccel
CORE    := ../core
SIMTOK  := ../simtok

ARCH    ?= x86-64-v3
WARN    := -Wall -Wextra -pedantic -Wshadow -Wno-unused-parameter
# The compiler flags of ../core/Makefile in the same order; $(1) is the -march.
CFL      = -std=c11 -O2 -march=$(1) -ffp-contract=off -fno-fast-math $(WARN) -fvisibility=hidden -fPIC -pthread \
           -D_POSIX_C_SOURCE=200809L -I$(CORE)/include
LDFLAGS := -pthread
SOFLAGS  = -shared $(LDFLAGS) -Wl,-soname,libsimaccel_core.so.0 -Wl,--no-undefined -Wl,--version-script=$(BUILD)/exports.map

SRCS := $(sort $(wildcard $(CORE)/src/*.c))
HDRS := $(wildcard $(CORE)/src/*.h) $(CORE)/include/simaccel_core.h

all: libs $(BUILD)/libsimtok.so
libs: $(BUILD)/$(LIBNAME).so $(BUILD)/v2/$(LIBNAME).so

# --- the exported symbols: the SAC_API functions of the public header ----------------------------------------------------
$(BUILD)/exports.map: $(CORE)/include/simaccel_core.h Makefile
	@mkdir -p $(BUILD)
	{ echo '{'; echo '  global:'; \
	  sed -n 's/^SAC_API[[:space:]].*[^A-Za-z0-9_]\(sac_[A-Za-z0-9_]*\)[[:space:]]*(.*/    \1;/p' $(CORE)/include/simaccel_core.h | sort -u; \
	  echo '  local:'; echo '    *;'; echo '};'; } > $@

# --- the core library; the objects of one variant live in a directory of their own -----------------------------------------
define VARIANT
$(1)/obj/%.o: $(CORE)/src/%.c $(HDRS)
	@mkdir -p $(1)/obj
	$(CC) $$(call CFL,$(2)) -c -o $$@ $$<
$(1)/$(LIBNAME).so: $$(patsubst $(CORE)/src/%.c,$(1)/obj/%.o,$$(SRCS)) $(BUILD)/exports.map
	$(CC) $$(SOFLAGS) -o $$@ $$(patsubst $(CORE)/src/%.c,$(1)/obj/%.o,$$(SRCS))
endef
$(eval $(call VARIANT,$(BUILD),$(ARCH)))
$(eval $(call VARIANT,$(BUILD)/v2,x86-64-v2))

# --- the tokenizer library: the simtok Makefile with its own flags, the output in our build directory ------------------------
$(BUILD)/libsimtok.so: $(SIMTOK)/src/simtok.c $(SIMTOK)/src/simtok_test.h $(CORE)/../interfaces/simtok.h
	$(MAKE) -C $(SIMTOK) CC=$(CC) BUILD=$(abspath $(BUILD)) $(abspath $(BUILD))/libsimtok.so

.PHONY: all libs
