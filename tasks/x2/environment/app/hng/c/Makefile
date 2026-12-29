# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# hng C library (immutable source). Builds libhng.so, libhng.a and the golden-vector checker.
#   make            build into $(OUT) (default: build/)
#   make check      run the golden vectors
CC ?= cc
AR ?= ar
OUT ?= build
CFLAGS ?= -O2
CFLAGS += -std=c11 -Wall -Wextra -fPIC
LDFLAGS ?=

.PHONY: all check clean

all: $(OUT)/libhng.so $(OUT)/libhng.a $(OUT)/hng_golden

$(OUT):
	mkdir -p $(OUT)

$(OUT)/hng.o: hng.c hng.h | $(OUT)
	$(CC) $(CFLAGS) -c hng.c -o $@

$(OUT)/libhng.so: $(OUT)/hng.o
	$(CC) -shared $(LDFLAGS) -o $@ $(OUT)/hng.o

$(OUT)/libhng.a: $(OUT)/hng.o
	$(AR) rcs $@ $(OUT)/hng.o

$(OUT)/hng_golden: hng_golden.c $(OUT)/libhng.a
	$(CC) $(CFLAGS) hng_golden.c $(OUT)/libhng.a -o $@

check: $(OUT)/hng_golden
	$(OUT)/hng_golden ../vectors/golden-v1.tsv ../vectors/golden-v2.tsv

clean:
	rm -rf $(OUT)
