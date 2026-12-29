# SimAccel daemon, model store builder and fabric service.
GO      ?= go
CC      ?= gcc
BUILD   := $(CURDIR)/build
BIN     := $(CURDIR)/bin
CORE    := $(BUILD)/core/libsimaccel_core.a
GOBINDIR := $(patsubst %/,%,$(dir $(shell command -v $(GO) 2>/dev/null)))
ifeq ($(GOBINDIR),)
$(error the Go toolchain is not found: put `go` in PATH or run `make GO=/path/to/go`)
endif
export PATH := $(GOBINDIR):$(PATH)
export PYTHONDONTWRITEBYTECODE := 1
# internal/sac/sac.go links the core from daemon/build/core. Keep this path fixed so
# CGO_LDFLAGS does not embed a machine-specific directory in the binary.
GOFLAGS_BUILD := -trimpath -buildvcs=false
CC_VERSION    := $(shell $(CC) --version | head -1)
CORE_FLAGS    := -std=c11 -O2 -march=x86-64-v3 -ffp-contract=off -fno-fast-math
LDFLAGS_GO    := -s -w -buildid= -X 'infracraftbench/simaccel/daemon/internal/buildinfo.CC=$(CC_VERSION)' -X 'infracraftbench/simaccel/daemon/internal/buildinfo.CoreFlags=$(CORE_FLAGS)'
SRC := $(shell find . -name '*.go' -not -path './build/*') go.mod go.sum

all: $(BIN)/simaccel-daemon $(BIN)/simaccel-mkstore $(BIN)/simfabric $(BIN)/simaccel-control

$(CORE): $(wildcard ../core/src/*.c ../core/src/*.h ../core/include/*.h)
	$(MAKE) -C ../core BUILD=$(BUILD)/core $(BUILD)/core/libsimaccel_core.a

core: $(CORE)

$(BIN)/%: $(CORE) $(SRC)
	@mkdir -p $(BIN)
	$(GO) build $(GOFLAGS_BUILD) -ldflags "$(LDFLAGS_GO)" -o $@ ./cmd/$*

.PHONY: all core
