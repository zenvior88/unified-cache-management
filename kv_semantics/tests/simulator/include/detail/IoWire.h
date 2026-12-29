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
#include <functional>
#include <vector>

namespace sim::io {

// Test-side codec for the KV IO wire format. It mirrors
// kv_semantics/src/trans/proto/kv_protocol.h and must stay in sync with it; the
// contract test compares both codecs. The comment on each field names the
// dwords it occupies, and fields whose meaning is not documented in the
// protocol keep their wire name. This file depends on the standard library
// only, so the simulator stays independent of the production sources.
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

inline constexpr std::size_t kSqeDwords = 16;
inline constexpr std::size_t kCqeDwords = 4;
// A key is 8 bytes; a key entry occupies 4 dwords and its last 8 bytes are
// reserved and must stay zero.
inline constexpr std::size_t kKeyBytes = 8;
inline constexpr std::size_t kKeyEntryDwords = 4;
inline constexpr std::size_t kKeyEntryBytes = kKeyEntryDwords * sizeof(std::uint32_t);
// Store and Retrieve carry their key entry here, inside the header dwords.
inline constexpr std::size_t kSingleKeyDword = 12;
// Batch entries start after the header and occupy 9 dwords each.
inline constexpr std::size_t kBatchEntryDwords = 9;
inline constexpr std::size_t kBatchEntryBytes = kBatchEntryDwords * sizeof(std::uint32_t);
inline constexpr std::uint16_t kMaxBatchNumber = 110;
inline constexpr std::uint32_t kFixedBits = 0x1;
inline constexpr std::uint32_t kDptrStandard = 0x40;
inline constexpr std::uint32_t kDptrBatch = 0x1;

using Key = std::array<std::uint8_t, kKeyBytes>;

// The buffers the codec moves around, and the lists a request carries.
using Bytes = std::vector<std::uint8_t>;
using Dwords = std::vector<std::uint32_t>;
using KeyList = std::vector<Key>;

// One entry of a batch request.
struct BatchEntry {
    std::uint32_t offset{};         // entry dword 0
    Key key{};                      // entry dwords 1-2; dwords 3-4 stay zero
    std::uint64_t bufferAddress{};  // entry dwords 5-6
    std::uint32_t bufferMrKey{};    // entry dwords 7-8
    std::uint32_t length{};         // entry dword 7, low 24 bits
};

using BatchEntryList = std::vector<BatchEntry>;

// One packed submission entry. Fields an opcode does not use stay zero.
// replyByWrite marks a completion written to responseAddress instead of the
// posted receive buffer. KeepAlive packs the command dword and the reply target
// and nothing else, so every other field of it is left out.
struct Sqe {
    std::uint16_t cid{};                    // dword 0, high half
    Opcode opcode{Opcode::kStore};          // dword 0, low byte
    std::uint32_t fixedBits{kFixedBits};    // dword 0, bits 14-15; not KeepAlive
    bool replyByWrite{};                    // dword 0, bit 13; not Store and Retrieve
    std::uint32_t namespaceId{};            // dword 1; not KeepAlive
    std::uint8_t dtype{};                   // dword 2; Store and BatchStore
    std::uint8_t dspec{};                   // dword 2; Store and BatchStore
    std::uint64_t responseAddress{};        // dwords 3-4
    std::uint32_t responseMrKey{};          // dword 5
    std::uint64_t bufferAddress{};          // dwords 6-7; Store and Retrieve
    std::uint32_t bufferMrKey{};            // dwords 8-9; Store and Retrieve
    std::uint32_t bufferLength{};           // dword 8, low 24 bits
    std::uint32_t dptrType{kDptrStandard};  // dword 9, high byte
    std::uint32_t offset{};                 // dword 10; Store and Retrieve
    std::uint16_t batchNumber{};            // dword 10, low 16 bits
    bool sc{};                              // dword 10, bit 16; Exist
    bool lr{};                              // dword 11, bit 31; not Delete and Exist
    std::uint32_t length{};                 // dword 11, low 24 bits; Store and Retrieve
    // Store and Retrieve: one key entry at dword 12. Delete and Exist:
    // batchNumber key entries from dword 16 on.
    KeyList keys;
    // BatchStore and BatchRetrieve: batchNumber entries from dword 16 on.
    BatchEntryList entries;
};

// Malformed input and unsupported opcodes raise std::invalid_argument.
Sqe DecodeSqe(const std::uint32_t* data, std::size_t dwords);
Dwords EncodeSqe(const Sqe& sqe);

struct Cqe {
    std::array<std::uint32_t, 3> head{};  // dwords 0-2; Exist counts existing keys in dword 0
    std::uint16_t cid{};                  // dword 3, low half
    std::uint16_t status{};               // dword 3, from bit 17
    Dwords result;                        // dword 4 on
};

// Writes dwords 0 to 2 and the result, then publishes dword 3. Publishing last
// is what lets a reader poll dword 3 and then trust the rest of the record.
void PublishCqe(std::uint32_t* flagBuffer, const Cqe& cqe);

// A completion as the client reads it back.
struct CqeView {
    std::uint16_t cid{};
    std::uint16_t status{};
    // Exist only.
    std::uint16_t existingKeyNumber{};
    // One entry per key: one bit for Exist and Delete, four bits for the batch
    // opcodes. Store, Retrieve and KeepAlive leave it empty.
    Bytes resultBuffer;
};

CqeView DecodeCqe(const std::uint32_t* data, Opcode opcode, std::uint16_t batchNumber);

// Result buffer builders used by the backend: one bit per key, and four bits
// per key.
Dwords PackResultBits(const std::vector<bool>& bits);
Dwords PackResultNibbles(const Bytes& values);

// The dwords a result buffer of this opcode and batch size occupies: one bit
// per key for Delete and Exist, four bits for the batch opcodes, and none for
// the single key opcodes and for KeepAlive.
constexpr std::size_t ResultDwords(Opcode opcode, std::uint16_t batchNumber)
{
    const auto keys = static_cast<std::size_t>(batchNumber);
    switch (opcode) {
        case Opcode::kDelete:
        case Opcode::kExist: return (keys + 31) / 32;
        case Opcode::kBatchStore:
        case Opcode::kBatchRetrieve: return (keys + 7) / 8;
        default: return 0;
    }
}

// Maps a request buffer address to the CPU memory behind it. Batch requests
// carry one address per entry, so the backend needs a resolver instead of a
// single buffer.
using AddressResolver = std::function<std::uint8_t*(std::uint64_t address, std::size_t length)>;

// One message of the socket transport between the client side and a node
// process. A real DPU reaches client memory over RDMA; a socket cannot, so the
// bytes the request refers to travel with the request.
// One client memory range the request refers to, and where its bytes sit in the
// frame payload.
struct IoSegment {
    std::uint64_t address{};
    std::uint32_t length{};
    std::uint32_t payloadOffset{};
};

using SegmentList = std::vector<IoSegment>;

struct IoFrame {
    std::uint32_t nodeId{};
    std::uint16_t cid{};
    // The complete SQE dword grid, as the codec produced it.
    Dwords sqe;
    // Client memory ranges the request refers to.
    SegmentList segments;
    // Bytes the request writes into the device, or bytes the device returns.
    Bytes payload;
};

// Frame layout, all integers little endian:
//   magic "KVIO" | nodeId | cid | reserved | sqe dwords | payload bytes |
//   segment count | segments | sqe dwords | payload
Bytes EncodeFrame(const IoFrame& frame);

// Throws std::invalid_argument when the bytes are not a complete frame.
IoFrame DecodeFrame(const std::uint8_t* data, std::size_t size);

// Resolves a request address to the bytes the frame carries, or nullptr when
// the address is not covered. The resolver borrows the frame, so it must not
// outlive it; the device writes read data through the returned pointer.
AddressResolver MakeFrameResolver(const IoFrame& frame);

inline constexpr std::size_t kFrameHeaderBytes = 24;
inline constexpr std::size_t kFrameSegmentBytes = 16;

}  // namespace sim::io
