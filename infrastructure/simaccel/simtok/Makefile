# Simtok runtime; the frozen vocabulary is distributed with the tasks.
CC      ?= cc
BUILD   ?= $(CURDIR)/build
IFACE   := ../interfaces
CFLAGS  := -std=c11 -O2 -Wall -Wextra -pedantic -Werror
SOFLAGS := -fPIC -shared -fvisibility=hidden

all: $(BUILD)/libsimtok.so

$(BUILD)/libsimtok.so: src/simtok.c src/simtok_test.h $(IFACE)/simtok.h
	@mkdir -p $(BUILD)
	$(CC) $(CFLAGS) $(SOFLAGS) -I$(IFACE) -Isrc -o $@ src/simtok.c

.PHONY: all
