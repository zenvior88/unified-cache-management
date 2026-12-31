// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#pragma once

#include <mutex>
#include "detail/Process.h"
#include "detail/WorkerControl.h"

namespace sim::detail {
inline constexpr unsigned kValueBytes = 1U << 20;

struct DataPlaneWorker {
    DataPlaneWorker(int fd, const Json& init, const io::Endpoint& endpoint);
    ~DataPlaneWorker();
    void Ready();
    bool Service();

    int fd;
    std::uint32_t id;
    std::mutex mutex;
    io::MemoryIoBackend backend;
    io::Handle handle;
    WorkerControl control;
    std::uint64_t rdmaReads{}, rdmaWrites{};
};

void RunSocket(int fd, const Json& init, const io::Endpoint& endpoint);
void RunRoce(int fd, const Json& init, const io::Endpoint& endpoint);
}  // namespace sim::detail
