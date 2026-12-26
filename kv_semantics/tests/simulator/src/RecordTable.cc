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

#include "detail/RecordTable.h"
#include <fstream>
#include <stdexcept>
#include <nlohmann/json.hpp>

namespace ucm::kv::simulator::detail {
namespace {
using Json = nlohmann::json;

const char* StateName(RecordState state)
{
    switch (state) {
        case RecordState::kPending: return "pending";
        case RecordState::kRegistered: return "registered";
        case RecordState::kJoined: return "joined";
        case RecordState::kStandalone: return "standalone";
        case RecordState::kPurged: return "purged";
    }
    return "registered";
}

RecordState ParseState(const std::string& name)
{
    if (name == "pending") return RecordState::kPending;
    if (name == "joined") return RecordState::kJoined;
    if (name == "standalone") return RecordState::kStandalone;
    if (name == "purged") return RecordState::kPurged;
    return RecordState::kRegistered;
}

}  // namespace

RecordTable::RecordTable(std::filesystem::path path) : path_(std::move(path)) { Load(); }

void RecordTable::Load()
{
    std::lock_guard lock(mutex_);
    rows_.clear();
    std::ifstream in(path_);
    if (!in.is_open()) return;
    Json stored;
    in >> stored;
    for (const auto& entry : stored.at("records")) {
        RecordRow row;
        row.node_id = entry.at("node").get<uint32_t>();
        row.osd_id = entry.value("osd", -1);
        row.uuid = entry.value("uuid", std::string{});
        row.key = entry.value("key", std::string{});
        row.state = ParseState(entry.value("state", std::string{"registered"}));
        rows_[row.node_id] = row;
    }
}

void RecordTable::SaveLocked() const
{
    Json stored;
    stored["records"] = Json::array();
    for (const auto& [node_id, row] : rows_) {
        stored["records"].push_back({
            {"node",  node_id            },
            {"osd",   row.osd_id         },
            {"uuid",  row.uuid           },
            {"key",   row.key            },
            {"state", StateName(row.state)}
        });
    }
    const auto temporary = path_.string() + ".tmp";
    {
        std::ofstream out(temporary, std::ios::trunc);
        if (!out.is_open()) throw std::runtime_error("Cannot write the record table");
        out << stored.dump();
    }
    std::filesystem::rename(temporary, path_);
}

const RecordRow* RecordTable::FindLocked(uint32_t node_id) const
{
    const auto it = rows_.find(node_id);
    return it == rows_.end() ? nullptr : &it->second;
}

const RecordRow* RecordTable::Find(uint32_t node_id) const
{
    std::lock_guard lock(mutex_);
    return FindLocked(node_id);
}

bool RecordTable::Get(uint32_t node_id, RecordRow* row) const
{
    std::lock_guard lock(mutex_);
    const auto* found = FindLocked(node_id);
    if (found == nullptr) { return false; }
    *row = *found;
    return true;
}

const RecordRow* RecordTable::FindByUuid(const std::string& uuid) const
{
    std::lock_guard lock(mutex_);
    for (const auto& [node_id, row] : rows_)
        if (row.uuid == uuid && row.state != RecordState::kPurged) return &row;
    return nullptr;
}

bool RecordTable::UuidTaken(const std::string& uuid, uint32_t node_id) const
{
    std::lock_guard lock(mutex_);
    for (const auto& [id, row] : rows_)
        if (row.uuid == uuid && row.state != RecordState::kPurged && id != node_id) return true;
    return false;
}

void RecordTable::Upsert(const RecordRow& row)
{
    std::lock_guard lock(mutex_);
    rows_[row.node_id] = row;
    SaveLocked();
}

std::string RecordTable::AdmitStart(uint32_t node_id) const
{
    std::lock_guard lock(mutex_);
    const auto* row = FindLocked(node_id);
    if (row == nullptr) return {};                     // first start registers
    if (row->state == RecordState::kStandalone) return "node is retired";
    if (row->state == RecordState::kPurged) return {};  // register a new identity
    if (row->state == RecordState::kPending) {
        // A previous attempt stored the UUID and stopped before the monitor
        // answered. Continue with the same UUID so no OSD id is left behind.
        return row->uuid.empty() ? "pending registration has no UUID" : std::string{};
    }
    if (row->osd_id < 0 || row->uuid.empty() || row->key.empty())
        return "recorded identity is incomplete";
    return {};
}

std::string RecordTable::AdmitRegister(uint32_t node_id, const std::string& uuid) const
{
    std::lock_guard lock(mutex_);
    for (const auto& [id, row] : rows_)
        if (row.uuid == uuid && row.state != RecordState::kPurged && id != node_id)
            return "uuid already belongs to node " + std::to_string(id);
    const auto* row = FindLocked(node_id);
    // A node without a row, or one whose identity was released, may register.
    if (row == nullptr || row->state == RecordState::kPurged) return {};
    // Otherwise it may only continue with the UUID it already owns.
    return row->uuid == uuid ? std::string{} : "node already owns another identity";
}

std::string RecordTable::AdmitJoin(uint32_t node_id) const
{
    std::lock_guard lock(mutex_);
    const auto* row = FindLocked(node_id);
    if (row == nullptr || row->state == RecordState::kPending) return "node has no identity";
    if (row->state == RecordState::kJoined) return "node is already in the cluster";
    if (row->state != RecordState::kRegistered) return "node is not available for joining";
    return {};
}

std::string RecordTable::AdmitLeave(uint32_t node_id) const
{
    std::lock_guard lock(mutex_);
    const auto* row = FindLocked(node_id);
    if (row == nullptr) return "node has no identity";
    if (row->state != RecordState::kJoined) return "node is not in the cluster";
    return {};
}

std::string RecordTable::AdmitRetire(uint32_t node_id) const
{
    std::lock_guard lock(mutex_);
    const auto* row = FindLocked(node_id);
    if (row == nullptr) return "node has no identity";
    if (row->state == RecordState::kJoined) return "complete the scale-in first";
    if (row->state != RecordState::kRegistered && row->state != RecordState::kStandalone)
        return "node cannot be retired";
    return {};
}

std::string RecordTable::AdmitPurge(uint32_t node_id) const
{
    std::lock_guard lock(mutex_);
    const auto* row = FindLocked(node_id);
    if (row == nullptr) return "node has no identity";
    if (row->state != RecordState::kStandalone) return "retire the node first";
    return {};
}

}  // namespace ucm::kv::simulator::detail
