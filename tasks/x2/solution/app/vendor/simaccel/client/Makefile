# SimAccel C ABI client: release build and installation only.
ifeq ($(origin CC),default)
CC := gcc
endif
PY         ?= python3
BUILD      ?= build
WERROR     ?= 1
IFACE      := ../interfaces
SRC        := src
STD     := -std=c11 -D_GNU_SOURCE
WARN    := -Wall -Wextra -pedantic -Wshadow -Wconversion -Wvla -Wstack-usage=4096 -Wstrict-prototypes -Wmissing-prototypes -Wformat=2
ifeq ($(WERROR),1)
WARN    += -Werror
endif
HARDEN  := -fstack-protector-strong -fstack-clash-protection -fcf-protection=full -D_FORTIFY_SOURCE=2
CODEGEN := -O2 -march=x86-64 -mtune=generic -fPIC -fvisibility=hidden -pthread
REPRO   := -ffile-prefix-map=$(abspath ..)=.
CFLAGS   = $(STD) $(CODEGEN) $(WARN) $(HARDEN) $(REPRO) -I$(SRC) -I$(IFACE) -I$(BUILD)
SOFLAGS  = -shared -pthread -Wl,-soname,$(1) -Wl,--version-script=$(2) -Wl,--no-undefined -Wl,-z,defs -Wl,-z,relro,-z,now,-z,noexecstack \
           -Wl,--hash-style=gnu -Wl,-O1 -Wl,--build-id=sha1

SRCS := $(sort $(wildcard $(SRC)/*.c))
SHDRS := $(sort $(wildcard $(SRC)/*.h))
HDRS := $(SHDRS) $(IFACE)/simaccel.h Makefile
OBJ_R := $(patsubst $(SRC)/%.c,$(BUILD)/obj/%.o,$(SRCS))

all: $(BUILD)/libsimaccel.so

PREFIX ?= /opt/infracraftbench
DESTDIR ?=
LICENSE_DIR ?= /usr/share/licenses/infracraftbench
install: $(BUILD)/libsimaccel.so
	install -d "$(DESTDIR)$(PREFIX)/lib" "$(DESTDIR)$(PREFIX)/include" "$(DESTDIR)$(LICENSE_DIR)"
	install -m 0755 $(BUILD)/libsimaccel.so "$(DESTDIR)$(PREFIX)/lib/libsimaccel.so"
	install -m 0644 $(IFACE)/simaccel.h "$(DESTDIR)$(PREFIX)/include/simaccel.h"
	install -m 0644 ../../../../LICENSE "$(DESTDIR)$(LICENSE_DIR)/"
	cmp $(BUILD)/libsimaccel.so "$(DESTDIR)$(PREFIX)/lib/libsimaccel.so"
	cd "$(DESTDIR)$(PREFIX)" && sha256sum lib/libsimaccel.so include/simaccel.h > libsimaccel.sha256

.PHONY: install

$(BUILD)/sa_srchash.h: FORCE
	@mkdir -p $(BUILD)
	@h=$$(sha256sum $(SRCS) $(SHDRS) $(IFACE)/simaccel.h | sha256sum | cut -c1-16); \
	  printf '#define SA_SRC_HASH "%s"\n' "$$h" > $@.tmp; \
	  if cmp -s $@.tmp $@; then rm -f $@.tmp; else mv $@.tmp $@; fi
$(BUILD)/obj/sa_internal.o: $(BUILD)/sa_srchash.h
FORCE:

SA_NAMES = sed -n 's/^SA_API[[:space:]].*[^A-Za-z0-9_]\(sa_[A-Za-z0-9_]*\)[[:space:]]*(.*/    \1;/p'
$(BUILD)/exports.map: $(IFACE)/simaccel.h Makefile
	@mkdir -p $(BUILD)
	{ echo '{'; echo '  global:'; $(SA_NAMES) $(IFACE)/simaccel.h | LC_ALL=C sort -u; echo '  local:'; echo '    *;'; echo '};'; } > $@

$(BUILD)/obj/%.o: $(SRC)/%.c $(HDRS)
	@mkdir -p $(BUILD)/obj
	$(CC) $(CFLAGS) -c -o $@ $<
$(BUILD)/libsimaccel.so: $(OBJ_R) $(BUILD)/exports.map
	$(CC) $(call SOFLAGS,libsimaccel.so,$(BUILD)/exports.map) -o $@ $(OBJ_R)


.PHONY: all FORCE
