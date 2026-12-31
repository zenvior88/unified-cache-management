// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#include <charconv>
#include <iostream>
#include <poll.h>
#include "IoWorker.h"
#include "detail/DataPlaneWorker.h"

namespace sim::detail {
namespace {
std::unique_ptr<io::IoStore> StoreOf(const Json& init)
{
    const auto path = init.value("store", std::string{});
    if (!path.empty()) return std::make_unique<io::FileIoStore>(path);
    if (init.at("transport") == "roce") return std::make_unique<io::MemoryIoStore>(kValueBytes);
    return std::make_unique<io::MemoryIoStore>();
}
}  // namespace

DataPlaneWorker::DataPlaneWorker(int channel, const Json& init, const io::Endpoint& endpoint)
    : fd(channel),
      id(init.at("id").get<std::uint32_t>()),
      backend(
          {
              {io::EndpointKey(endpoint), id}
},
          StoreOf(init)),
      handle(backend.Connect(endpoint)),
      control(id, endpoint, backend)
{
}

DataPlaneWorker::~DataPlaneWorker() { backend.Disconnect({handle}); }

void DataPlaneWorker::Ready()
{
    sendPacket(fd, {
                       {"result", true}
    });
}

bool DataPlaneWorker::Service()
{
    pollfd channel{fd, POLLIN, 0};
    const auto ready = ::poll(&channel, 1, 0);
    if (!ready || (ready < 0 && errno == EINTR)) return true;
    if (ready < 0) throw std::runtime_error(WithErrno("poll control channel failed"));
    const auto request = receivePacket(fd, -1);
    if (request.is_null()) return false;
    try {
        std::lock_guard lock(mutex);
        auto result = control.Apply(request);
        if (request.at(iocmd::Op) == iocmd::Status) {
            result[iocmd::field::RdmaReads] = rdmaReads;
            result[iocmd::field::RdmaWrites] = rdmaWrites;
        }
        sendPacket(fd, {
                           {"result", std::move(result)}
        });
    } catch (const std::exception& error) {
        sendPacket(fd, {
                           {"error", error.what()}
        });
    }
    return true;
}
}  // namespace sim::detail

int main(int argc, char** argv)
{
    using namespace sim::detail;
    if (argc != 2) return 2;
    const std::string_view arg(argv[1]);
    int fd;
    auto [end, ec] = std::from_chars(arg.begin(), arg.end(), fd);
    if (ec != std::errc{} || end != arg.end() || fd < 0) return 2;
    try {
        const auto init = receivePacket(fd, -1);
        const auto endpoint = EndpointOf(init.at("address").get<std::string>());
        const auto transport = init.at("transport").get<std::string>();
        if (transport == "socket") {
            RunSocket(fd, init, endpoint);
            return 0;
        }
#ifdef KV_HAS_ROCE
        if (transport == "roce") {
            RunRoce(fd, init, endpoint);
            return 0;
        }
#endif
        throw std::runtime_error("unsupported transport: " + transport);
    } catch (const std::exception& error) {
        std::cerr << "kv-dataplane-worker: " << error.what() << std::endl;
        try {
            sendPacket(fd, {
                               {"error", error.what()}
            });
        } catch (...) {
        }
        return 1;
    }
}
