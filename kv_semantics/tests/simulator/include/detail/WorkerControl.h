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

// The control channel of a data-plane node process: one JSON request in, one
// JSON result out. It drives the device of the node and reports what the device
// observed, so the worker executable only has to start its two channels and a
// test only has to name an operation.

#include <cstdint>
#include <nlohmann/json.hpp>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include "IoBackend.h"
#include "detail/MemoryIoBackend.h"

namespace sim::detail {

io::Endpoint EndpointOf(const std::string& address);

// Names used by the worker and its clients for opcodes and keys.
std::string OpcodeName(io::Opcode opcode);
io::ViolationRecord ViolationFromJson(const nlohmann::json& item);
io::RequestRecord RequestFromJson(const nlohmann::json& item);

class WorkerControl {
public:
    using Json = nlohmann::json;

    WorkerControl(std::uint32_t id, io::Endpoint endpoint, io::MemoryIoBackend& backend);

    // Applies one control request and returns its result. Throws
    // std::invalid_argument for a malformed request and std::runtime_error for
    // an operation it does not know, which the channel turns into an error
    // packet.
    Json Apply(const Json& request);

private:
    // Every operation reads its own fields, so the table below can name them
    // uniformly.
    using Handler = Json (WorkerControl::*)(const Json&);

    static const std::vector<std::pair<std::string_view, Handler>>& Handlers();

    Json SetNamespaces(const Json& request);
    Json SetBusy(const Json& request);
    Json SetLinkFailure(const Json& request);
    Json SetDelay(const Json& request);
    Json SetDropCompletions(const Json& request);
    Json SetForcedEntryResult(const Json& request);
    Json ClearForcedEntryResults(const Json& request);
    Json SetMembershipPolicy(const Json& request);
    Json Status(const Json& request);
    Json Violations(const Json& request);
    Json Requests(const Json& request);

    const std::uint32_t id_;
    const io::Endpoint endpoint_;
    io::MemoryIoBackend& backend_;
    io::NodeSet served_;
};

}  // namespace sim::detail
