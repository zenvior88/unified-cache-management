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
#include <optional>
#include <string>
#include <vector>
#include "detail/IoWire.h"

namespace ucm::kv::simulator::io {

using Handle = std::uint32_t;
inline constexpr Handle kInvalidHandle = 0;

struct Endpoint {
    std::string ip;
    std::uint16_t port{};
};

// Maps a request buffer address to the CPU memory behind it. Batch requests
// carry one address per entry, so the backend needs a resolver instead of a
// single buffer.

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
    virtual void Disconnect(const std::vector<Handle>& handles) = 0;
    virtual bool ResolveNode(Handle handle, std::uint32_t& node) const = 0;

    // Returns the completion the caller should publish, or std::nullopt when the
    // completion is dropped on purpose.
    virtual std::optional<Cqe> Submit(const IoRequest& request) = 0;
};

}  // namespace ucm::kv::simulator::io
