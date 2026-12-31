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

#include <array>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace sim::io {

enum class Opcode : std::uint8_t {
    kStore = 0x1,
    kRetrieve = 0x2,
    kDelete = 0x8,
    kExist = 0xC,
    kBatchStore = 0x45,
    kBatchRetrieve = 0x46,
    kKeepAlive = 0xF4,
};

// KeepAlive is the probe of the data plane: it names no namespace, carries no
// key and no buffer, and it is the one opcode whose dword 0 leaves the fixed
// bits clear. Only the command dword and the reply target travel, so every
// other dword of its SQE has to stay zero. Its reply target follows the rule of
// every opcode that can reply by write: bit 13 set means the completion is
// written to dwords 3-5, clear means it travels in the posted receive buffer
// and dwords 3-5 stay zero.

// A key is 8 bytes.
inline constexpr std::size_t kKeyBytes = 8;
using Key = std::array<std::uint8_t, kKeyBytes>;

// The buffers the codec moves around, and the lists a request carries.
using Bytes = std::vector<std::uint8_t>;
using KeyList = std::vector<Key>;

// How a request for a namespace that the receiving node does not serve is
// handled.
enum class MembershipPolicy {
    // Serve it and record a violation, so a routing mistake shows up as a
    // failed assertion instead of silently misplaced data.
    kPermissive,
    // Refuse it with an error completion and leave the store untouched.
    kStrict,
};

// A request that reached a node which does not serve its namespace.
struct ViolationRecord {
    std::uint64_t sequence{};
    std::uint32_t node{};
    std::uint32_t namespaceId{};
    Opcode opcode{};
    std::uint16_t cid{};
    Key key{};
};

using ViolationList = std::vector<ViolationRecord>;

// One submitted request as the stub observed it.
struct RequestRecord {
    std::uint64_t sequence{};
    std::uint32_t node{};
    std::uint32_t namespaceId{};
    Opcode opcode{};
    std::uint16_t cid{};
    Key key{};
    std::uint32_t length{};
    std::uint16_t status{};
    // Keys of the request that were present before it ran.
    std::uint32_t matched{};
    // Every key the request carried, so batch grouping can be verified.
    KeyList keys;
};

using RequestList = std::vector<RequestRecord>;

inline constexpr std::uint16_t kStatusOk = 0x000;
inline constexpr std::uint16_t kStatusInvalidCommandOpcode = 0x001;
inline constexpr std::uint16_t kStatusInvalidField = 0x002;
inline constexpr std::uint16_t kStatusInternalError = 0x006;
inline constexpr std::uint16_t kStatusWriteFault = 0x280;
inline constexpr std::uint16_t kStatusUnrecoveredReadError = 0x281;
inline constexpr std::uint16_t kStatusUnwrittenBlock = 0x287;
inline constexpr std::uint16_t kStatusKeyNotExist = 0x701;
inline constexpr std::uint16_t kStatusOutOfCreateSize = 0x712;
inline constexpr std::uint16_t kStatusIoTimeout = 0x716;
inline constexpr std::uint16_t kStatusKeyAlreadyExisted = 0x723;
inline constexpr std::uint16_t kStatusResourceBusy = 0x731;
inline constexpr std::uint16_t kStatusCheckResultBuffer = 0x732;
inline constexpr std::uint16_t kStatusValueNotIntegrity = 0x733;

// Per key result values. A batch entry reports one of these in four bits.
inline constexpr std::uint8_t kBatchEntryOk = 0x0;
inline constexpr std::uint8_t kBatchEntryRetryAdvised = 0x1;
inline constexpr std::uint8_t kBatchEntryRetryNotAdvised = 0x2;
inline constexpr std::uint8_t kBatchEntryKeyNotFound = 0x3;
inline constexpr std::uint8_t kBatchEntryDataNotExist = 0x4;
inline constexpr std::uint8_t kBatchEntryNotIntegrity = 0x5;

}  // namespace sim::io
