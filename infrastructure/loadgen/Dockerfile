# The paired load generator is an independent asset. Context: infrastructure/.
ARG GO_IMAGE=golang:1.27
FROM ${GO_IMAGE} AS loadgen
WORKDIR /src
COPY go.mod go.sum ./
COPY loadgen/idload/ loadgen/idload/
COPY loadgen/idcheck/ loadgen/idcheck/
COPY fault-injection/idfs/ fault-injection/idfs/
COPY internal/kvp/ internal/kvp/
COPY internal/workload/ internal/workload/
RUN CGO_ENABLED=0 go build -mod=readonly -trimpath -buildvcs=false -o /out/ \
    ./loadgen/idload ./loadgen/idcheck ./fault-injection/idfs

FROM scratch
COPY --from=loadgen /out/ /infracraftbench-assets/
