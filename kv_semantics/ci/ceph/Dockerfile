ARG SOURCE
ARG KEEP_DELIVERED_SYMBOLS=0
FROM ${SOURCE} AS builder
ARG KEEP_DELIVERED_SYMBOLS
COPY export-sdk.sh /tmp/export-sdk.sh
RUN KEEP_DELIVERED_SYMBOLS=${KEEP_DELIVERED_SYMBOLS} bash /tmp/export-sdk.sh

# Same distribution and Python ABI as the pinned development image.
FROM ubuntu:22.04
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        g++ make cmake jq libgtest-dev nlohmann-json3-dev python3-prettytable \
        libgoogle-perftools4 libsnappy1v5 liblz4-1 libblkid1 libudev1 librdmacm1 \
        libssl-dev libzstd-dev libaio-dev libibverbs-dev libboost-dev libfmt-dev \
        libkeyutils-dev libcap-ng-dev uuid-dev zlib1g-dev libgoogle-perftools-dev && \
    rm -rf /var/lib/apt/lists/*
COPY --from=builder /sdk/ /
COPY CMakeLists.txt /ceph/CMakeLists.txt
RUN cmake -S /ceph -B /ceph/build && \
    cmake --build /ceph/build --target ceph-common && \
    /ceph/build/bin/ceph --version && /ceph/build/bin/ceph-mon --version
