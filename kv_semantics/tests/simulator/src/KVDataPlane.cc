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

#include "KVDataPlane.h"
#include <csignal>
#include <stdexcept>
#include <utility>
#include "IoBackend.h"
#include "IoWorker.h"
#include "detail/Process.h"
#include "detail/WorkerControl.h"

namespace sim {
namespace {

constexpr char kWorker[] = "kv-dataplane-worker";

detail::Json Call(detail::Process& worker, double timeout, std::string_view op,
                  detail::Json fields = detail::Json::object())
{
    fields[detail::iocmd::Op] = std::string(op);
    return worker.call(fields, timeout);
}

detail::Json Page(detail::Process& worker, double timeout, std::string_view op, std::uint64_t since,
                  std::uint64_t limit)
{
    detail::Json fields;
    fields[detail::iocmd::field::Since] = since;
    fields[detail::iocmd::field::Limit] = limit;
    return Call(worker, timeout, op, std::move(fields));
}

}  // namespace

KVDataPlane::KVDataPlane(Config config) : config_(std::move(config))
{
    if (config_.controlPort <= 0 || config_.controlPort > 0xFFFF - kDataPortOffset) {
        throw std::invalid_argument("Invalid control port for a data plane");
    }
}

KVDataPlane::~KVDataPlane() = default;

bool KVDataPlane::Available([[maybe_unused]] DataTransport transport)
{
#ifndef KV_HAS_ROCE
    if (transport == DataTransport::Roce) return false;
#endif
    std::error_code error;
    return std::filesystem::exists(detail::resources() / kWorker, error);
}

std::uint16_t KVDataPlane::DataPort() const
{
    return static_cast<std::uint16_t>(config_.controlPort + kDataPortOffset);
}

std::string KVDataPlane::Address() const { return io::EndpointKey(config_.ip, DataPort()); }

bool KVDataPlane::IsRunning() const { return worker_ && worker_->running(); }

int KVDataPlane::Pid() const { return IsRunning() ? worker_->pid() : -1; }

detail::Process& KVDataPlane::Worker()
{
    if (!IsRunning()) { throw std::logic_error("Data plane is not running"); }
    return *worker_;
}

void KVDataPlane::Start()
{
    if (IsRunning()) { return; }
    if (!Available(config_.transport))
        throw std::runtime_error("Data-plane worker or requested transport unavailable");
    const std::vector<std::string> argv{(detail::resources() / kWorker).string()};
    auto child =
        std::make_unique<detail::Process>(config_.root, "dataplane-" + std::to_string(config_.id),
                                          argv, config_.shutdownTimeout, true);
    detail::Json init = {
        {"id",        config_.id},
        {"address",   Address() },
        {"transport", "socket"  }
    };
    if (config_.transport == DataTransport::Roce) {
        init["transport"] = "roce";
        init["device"] = config_.roceDevice;
    }
    child->call(init, config_.requestTimeout);
    worker_ = std::move(child);
    if (!served_.empty()) { Serve(served_); }
}

void KVDataPlane::Stop() { worker_.reset(); }

void KVDataPlane::Crash()
{
    Worker().Signal(SIGKILL);
    worker_.reset();
}

void KVDataPlane::Restart()
{
    Stop();
    Start();
}

void KVDataPlane::Serve(const std::vector<std::string>& namespaces)
{
    served_ = namespaces;
    Call(Worker(), config_.requestTimeout, detail::iocmd::SetNamespaces,
         {
             {detail::iocmd::field::Namespaces, served_}
    });
}

void KVDataPlane::SetBusy(bool busy)
{
    Call(Worker(), config_.requestTimeout, detail::iocmd::SetBusy,
         {
             {detail::iocmd::field::Busy, busy}
    });
}

void KVDataPlane::SetLinkFailure(bool failed)
{
    Call(Worker(), config_.requestTimeout, detail::iocmd::SetLinkFailure,
         {
             {detail::iocmd::field::Failed, failed}
    });
}

void KVDataPlane::SetDelay(int milliseconds)
{
    Call(Worker(), config_.requestTimeout, detail::iocmd::SetDelay,
         {
             {detail::iocmd::field::Milliseconds, milliseconds}
    });
}

void KVDataPlane::DropCompletions(bool drop)
{
    Call(Worker(), config_.requestTimeout, detail::iocmd::SetDropCompletions,
         {
             {detail::iocmd::field::Drop, drop}
    });
}

void KVDataPlane::ForceEntryResult(io::Opcode opcode, std::uint8_t code)
{
    Call(Worker(), config_.requestTimeout, detail::iocmd::SetForcedEntryResult,
         {
             {detail::iocmd::field::Opcode, detail::OpcodeName(opcode)},
             {detail::iocmd::field::Code,   code                      }
    });
}

void KVDataPlane::ClearForcedEntryResults()
{
    Call(Worker(), config_.requestTimeout, detail::iocmd::ClearForcedEntryResults);
}

void KVDataPlane::SetMembershipPolicy(io::MembershipPolicy policy)
{
    Call(Worker(), config_.requestTimeout, detail::iocmd::SetMembershipPolicy,
         {
             {detail::iocmd::field::Policy,
              policy == io::MembershipPolicy::kStrict ? "strict" : "permissive"}
    });
}

KVDataPlane::DeviceStatus KVDataPlane::Status()
{
    const auto status = Call(Worker(), config_.requestTimeout, detail::iocmd::Status);
    DeviceStatus device;
    device.node = status.at(detail::iocmd::field::Node).get<std::uint32_t>();
    device.ip = status.at(detail::iocmd::field::Ip).get<std::string>();
    device.port = status.at(detail::iocmd::field::Port).get<std::uint16_t>();
    device.rdmaReads = status.at(detail::iocmd::field::RdmaReads).get<std::uint64_t>();
    device.rdmaWrites = status.at(detail::iocmd::field::RdmaWrites).get<std::uint64_t>();
    device.entries = status.at(detail::iocmd::field::Entries).get<std::size_t>();
    for (const auto& id : status.at(detail::iocmd::field::Namespaces)) {
        device.namespaces.push_back(id.get<std::uint32_t>());
    }
    return device;
}

std::vector<io::ViolationRecord> KVDataPlane::Violations(std::uint64_t since, std::uint64_t limit)
{
    std::vector<io::ViolationRecord> records;
    for (const auto& item :
         Page(Worker(), config_.requestTimeout, detail::iocmd::Violations, since, limit)) {
        records.push_back(detail::ViolationFromJson(item));
    }
    return records;
}

std::vector<io::RequestRecord> KVDataPlane::Requests(std::uint64_t since, std::uint64_t limit)
{
    std::vector<io::RequestRecord> records;
    for (const auto& item :
         Page(Worker(), config_.requestTimeout, detail::iocmd::Requests, since, limit)) {
        records.push_back(detail::RequestFromJson(item));
    }
    return records;
}

}  // namespace sim
