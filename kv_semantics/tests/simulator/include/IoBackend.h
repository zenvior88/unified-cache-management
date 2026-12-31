/**
 * MIT License
 *
 * Copyright (c) 2026 Huawei Technologies Co., Ltd. All rights reserved.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 * */

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>
#include "IoWire.h"

namespace sim::io {

using Handle = std::uint32_t;
inline constexpr Handle kInvalidHandle = 0;

using HandleList = std::vector<Handle>;

struct Endpoint {
    std::string ip;
    std::uint16_t port{};
};

// "ip:port": the key a node table uses, and the address a process answers on.
inline std::string EndpointKey(std::string_view ip, std::uint32_t port)
{
    return std::string(ip) + ":" + std::to_string(port);
}

inline std::string EndpointKey(const Endpoint& endpoint)
{
    return EndpointKey(endpoint.ip, endpoint.port);
}

// One submitted request. The caller passes CPU views of the payload and flag
// buffers, which is what a provider that reports host-visible control buffers
// sees.
struct IoRequest {
    Handle handle{kInvalidHandle};
    const std::uint32_t* sqe{};
    std::size_t sqeDwords{};
    std::uint8_t* data{};
    std::size_t dataCapacity{};
    std::uint32_t* flag{};
    AddressResolver resolve;
};

// Data-plane stub boundary. It deliberately knows nothing about the production
// transport types; a thin adapter binds it to the real provider interface.
class IoBackend {
public:
    virtual ~IoBackend() = default;

    // Returns a new handle, or throws std::invalid_argument for an unknown endpoint.
    virtual Handle Connect(const Endpoint& endpoint) = 0;
    virtual void Disconnect(const HandleList& handles) = 0;

    // Returns the completion the caller should publish, or std::nullopt when the
    // completion is dropped on purpose.
    virtual std::optional<Cqe> Submit(const IoRequest& request) = 0;
};

using BackendPtr = std::shared_ptr<IoBackend>;

}  // namespace sim::io
