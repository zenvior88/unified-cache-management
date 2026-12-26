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
#include <filesystem>
#include <map>
#include <mutex>
#include <string>

namespace ucm::kv::simulator::detail {

// Lifecycle of one node as the controller side records it. The agent never
// sees this: it only receives commands.
enum class RecordState {
    kPending = 0,     // UUID chosen and stored, the monitor has not allocated an id yet
    kRegistered = 1,  // identity allocated, not in the KV cluster
    kJoined = 2,      // identity allocated and in the KV cluster
    kStandalone = 3,  // retirement phase 1 done, single machine mode
    kPurged = 4,      // retirement phase 2 done, identity released
};

struct RecordRow {
    uint32_t node_id = 0;
    int32_t osd_id = -1;
    std::string uuid;
    std::string key;
    RecordState state = RecordState::kRegistered;
};

// The table the controller side keeps. The simulator plays that side: it decides
// whether a node may register, which identity it reuses and when it joins or
// leaves the cluster. Every admission check answers before the agent is called,
// so a rejected command never reaches the agent.
class RecordTable {
public:
    explicit RecordTable(std::filesystem::path path);

    void Load();

    // Copies the row under the table lock, so the caller can read it safely
    // while other nodes change their own rows.
    bool Get(uint32_t node_id, RecordRow* row) const;
    const RecordRow* Find(uint32_t node_id) const;
    const RecordRow* FindByUuid(const std::string& uuid) const;
    // True when another node already claims this UUID.
    bool UuidTaken(const std::string& uuid, uint32_t node_id) const;
    void Upsert(const RecordRow& row);

    // Each check returns an empty string when the command may proceed, and the
    // reason the controller rejects it otherwise.
    std::string AdmitStart(uint32_t node_id) const;
    std::string AdmitRegister(uint32_t node_id, const std::string& uuid) const;
    std::string AdmitJoin(uint32_t node_id) const;
    std::string AdmitLeave(uint32_t node_id) const;
    std::string AdmitRetire(uint32_t node_id) const;
    std::string AdmitPurge(uint32_t node_id) const;

private:
    const RecordRow* FindLocked(uint32_t node_id) const;
    void SaveLocked() const;

    std::filesystem::path path_;
    // Nodes change membership from several threads, so every access is guarded.
    mutable std::mutex mutex_;
    std::map<uint32_t, RecordRow> rows_;
};

}  // namespace ucm::kv::simulator::detail
