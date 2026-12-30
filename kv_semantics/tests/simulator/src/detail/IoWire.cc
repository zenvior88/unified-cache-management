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

#include "IoWire.h"
#include <cstring>
#include <stdexcept>
#include <string>

namespace sim::io {
namespace {

Opcode DecodeOpcode(std::uint32_t raw)
{
    switch (raw & 0xFF) {
        case 0x1: return Opcode::kStore;
        case 0x2: return Opcode::kRetrieve;
        case 0x8: return Opcode::kDelete;
        case 0xC: return Opcode::kExist;
        case 0x45: return Opcode::kBatchStore;
        case 0x46: return Opcode::kBatchRetrieve;
        case 0xF4: return Opcode::kKeepAlive;
        default: break;
    }
    throw UnsupportedOpcode("unsupported KV opcode " + std::to_string(raw & 0xFF));
}

// Bits 8-12 and 14-15 of the command dword: a KeepAlive leaves all of them
// clear, where every other opcode carries the fixed bits in 14-15.
constexpr std::uint32_t kKeepAliveReservedCommandBits = 0xDF00U;

// The reply target of a KeepAlive follows the rule of every opcode that can
// reply by write: bit 13 set means the completion is written to the address and
// key of dwords 3-5, clear means it travels in the posted receive buffer and
// both stay zero.
void VerifyKeepAliveReply(bool replyByWrite, std::uint64_t address, std::uint32_t mrKey)
{
    if (replyByWrite && (address == 0 || mrKey == 0)) {
        throw InvalidField("KeepAlive: a reply by write needs a response address and key");
    }
    if (!replyByWrite && (address != 0 || mrKey != 0)) {
        throw InvalidField("KeepAlive: a posted reply keeps the response fields zero");
    }
}

bool CarriesKeyList(Opcode opcode) { return opcode == Opcode::kDelete || opcode == Opcode::kExist; }

bool CarriesEntries(Opcode opcode)
{
    return opcode == Opcode::kBatchStore || opcode == Opcode::kBatchRetrieve;
}

bool CarriesBitResults(Opcode opcode)
{
    return opcode == Opcode::kDelete || opcode == Opcode::kExist;
}

bool CarriesNibbleResults(Opcode opcode)
{
    return opcode == Opcode::kBatchStore || opcode == Opcode::kBatchRetrieve;
}

std::uint16_t BatchLimit(Opcode opcode)
{
    switch (opcode) {
        case Opcode::kBatchStore:
        case Opcode::kBatchRetrieve: return kMaxBatchNumber;
        case Opcode::kDelete: return kMaxDeleteBatchNumber;
        case Opcode::kExist: return kMaxExistBatchNumber;
        default: throw InvalidField("not a batch opcode");
    }
}

void VerifyBatchNumber(Opcode opcode, std::size_t count)
{
    if (count == 0 || count > BatchLimit(opcode)) {
        throw InvalidField("batch number out of range");
    }
}

Key ReadKey(const std::uint32_t* entry)
{
    Key key{};
    std::memcpy(key.data(), entry, kKeyBytes);
    return key;
}

// A key entry is 4 dwords: the key followed by 8 reserved bytes.
void WriteKeyEntry(std::uint32_t* entry, const Key& key)
{
    std::memset(entry, 0, kKeyEntryBytes);
    std::memcpy(entry, key.data(), kKeyBytes);
}

std::uint64_t ReadAddress(const std::uint32_t* data, std::size_t low)
{
    return (static_cast<std::uint64_t>(data[low + 1]) << 32) | data[low];
}

void WriteAddress(std::uint32_t* data, std::size_t low, std::uint64_t address)
{
    data[low] = static_cast<std::uint32_t>(address & 0xFFFFFFFFULL);
    data[low + 1] = static_cast<std::uint32_t>(address >> 32);
}

void WriteDtypeAndDspec(std::uint32_t* data, const Sqe& sqe)
{
    data[2] = ((sqe.dtype & 0x7) << 13) | ((sqe.dspec & 0x1F) << 8);
}

}  // namespace

Sqe DecodeSqe(const std::uint32_t* data, std::size_t dwords)
{
    if (data == nullptr || dwords < kSqeDwords) throw InvalidField("short SQE");

    Sqe sqe;
    sqe.cid = static_cast<std::uint16_t>(data[0] >> 16);
    sqe.fixedBits = (data[0] >> 14) & 0x3;
    sqe.replyByWrite = ((data[0] >> 13) & 0x1) != 0;
    sqe.opcode = DecodeOpcode(data[0]);
    sqe.namespaceId = data[1];
    sqe.responseAddress = ReadAddress(data, 3);
    sqe.responseMrKey = data[5];
    sqe.dptrType = data[9] >> 24;

    if (sqe.opcode == Opcode::kKeepAlive) {
        // The protocol pins the whole grid of a KeepAlive down, so a device
        // refuses one that carries anything else instead of answering it. The
        // checks are the ones KvKeepAliveProtocol::VerifyPackedBuffer makes.
        if (dwords != kSqeDwords) {
            throw InvalidField("KeepAlive: an SQE is exactly " + std::to_string(kSqeDwords) +
                               " dwords");
        }
        if ((data[0] & kKeepAliveReservedCommandBits) != 0) {
            throw InvalidField("KeepAlive: reserved bits non-zero in dword 0");
        }
        if (data[1] != 0 || data[2] != 0) {
            throw InvalidField("KeepAlive: reserved dwords 1-2 non-zero");
        }
        for (std::size_t index = 6; index < kSqeDwords; ++index) {
            if (data[index] != 0) {
                throw InvalidField("KeepAlive: reserved dword " + std::to_string(index) +
                                   " non-zero");
            }
        }
        VerifyKeepAliveReply(sqe.replyByWrite, sqe.responseAddress, sqe.responseMrKey);
        // The dwords the checks above pinned to zero are the namespace and the
        // dptr type the header read, so the request carries neither.
        return sqe;
    }

    if (CarriesEntries(sqe.opcode)) {
        sqe.batchNumber = static_cast<std::uint16_t>(data[10] & 0xFFFF);
        VerifyBatchNumber(sqe.opcode, sqe.batchNumber);
        sqe.lr = (data[11] >> 31) != 0;
        if (sqe.opcode == Opcode::kBatchStore) {
            sqe.dtype = static_cast<std::uint8_t>((data[2] >> 13) & 0x7);
            sqe.dspec = static_cast<std::uint8_t>((data[2] >> 8) & 0x1F);
        }
        const std::size_t needed =
            kSqeDwords + static_cast<std::size_t>(sqe.batchNumber) * kBatchEntryDwords;
        if (dwords < needed) throw InvalidField("short SQE batch entries");
        for (std::uint16_t index = 0; index < sqe.batchNumber; ++index) {
            const std::uint32_t* entry =
                data + kSqeDwords + static_cast<std::size_t>(index) * kBatchEntryDwords;
            BatchEntry decoded;
            decoded.offset = entry[0];
            decoded.key = ReadKey(entry + 1);
            decoded.bufferAddress = ReadAddress(entry, 5);
            decoded.bufferMrKey = ((entry[8] & 0xFFFFFF) << 8) | (entry[7] >> 24);
            decoded.length = entry[7] & 0xFFFFFF;
            if (decoded.length == 0) { throw InvalidField("batch entry length is zero"); }
            sqe.entries.push_back(decoded);
        }
        return sqe;
    }

    if (CarriesKeyList(sqe.opcode)) {
        sqe.batchNumber = static_cast<std::uint16_t>(data[10] & 0xFFFF);
        VerifyBatchNumber(sqe.opcode, sqe.batchNumber);
        sqe.sc = sqe.opcode == Opcode::kExist && ((data[10] >> 16) & 0x1) != 0;
        const std::size_t needed =
            kSqeDwords + static_cast<std::size_t>(sqe.batchNumber) * kKeyEntryDwords;
        if (dwords < needed) throw InvalidField("short SQE key list");
        for (std::uint16_t index = 0; index < sqe.batchNumber; ++index) {
            sqe.keys.push_back(
                ReadKey(data + kSqeDwords + static_cast<std::size_t>(index) * kKeyEntryDwords));
        }
        return sqe;
    }

    if (sqe.opcode == Opcode::kStore) {
        sqe.dtype = static_cast<std::uint8_t>((data[2] >> 13) & 0x7);
        sqe.dspec = static_cast<std::uint8_t>((data[2] >> 8) & 0x1F);
    }
    sqe.bufferAddress = ReadAddress(data, 6);
    sqe.bufferMrKey = ((data[9] & 0xFFFFFF) << 8) | (data[8] >> 24);
    sqe.bufferLength = data[8] & 0xFFFFFF;
    if (sqe.bufferLength == 0) { throw InvalidField("buffer length is zero"); }
    sqe.offset = data[10];
    sqe.lr = (data[11] >> 31) != 0;
    sqe.length = data[11] & 0xFFFFFF;
    sqe.keys.push_back(ReadKey(data + kSingleKeyDword));
    return sqe;
}

Dwords EncodeSqe(const Sqe& sqe)
{
    Dwords out(kSqeDwords, 0);

    if (sqe.opcode == Opcode::kKeepAlive) {
        // Only the command dword and the reply target travel: no fixed bits, no
        // namespace, no key and no buffer. The fields a KeepAlive does not use
        // are left out the way the production packer leaves them out.
        if (!sqe.keys.empty() || !sqe.entries.empty()) {
            throw InvalidField("KeepAlive carries no keys and no entries");
        }
        VerifyKeepAliveReply(sqe.replyByWrite, sqe.responseAddress, sqe.responseMrKey);
        out[0] =
            (static_cast<std::uint32_t>(sqe.cid) << 16) | static_cast<std::uint32_t>(sqe.opcode);
        if (sqe.replyByWrite) { out[0] |= (1U << 13); }
        WriteAddress(out.data(), 3, sqe.responseAddress);
        out[5] = sqe.responseMrKey;
        return out;
    }

    out[0] = (static_cast<std::uint32_t>(sqe.cid) << 16) | ((sqe.fixedBits & 0x3) << 14) |
             static_cast<std::uint32_t>(sqe.opcode);
    out[1] = sqe.namespaceId;
    WriteAddress(out.data(), 3, sqe.responseAddress);
    out[5] = sqe.responseMrKey;

    if (CarriesEntries(sqe.opcode)) {
        if (sqe.replyByWrite) { out[0] |= (1U << 13); }
        VerifyBatchNumber(sqe.opcode, sqe.entries.size());
        const auto count = static_cast<std::uint16_t>(sqe.entries.size());
        if (sqe.opcode == Opcode::kBatchStore) { WriteDtypeAndDspec(out.data(), sqe); }
        out[8] = count * static_cast<std::uint32_t>(kBatchEntryBytes);
        out[9] = kDptrBatch << 24;
        out[10] = count;
        out[11] = sqe.lr ? (1U << 31) : 0U;
        out.resize(kSqeDwords + static_cast<std::size_t>(count) * kBatchEntryDwords, 0);
        for (std::size_t index = 0; index < sqe.entries.size(); ++index) {
            const auto& entry = sqe.entries[index];
            std::uint32_t* base = out.data() + kSqeDwords + index * kBatchEntryDwords;
            base[0] = entry.offset;
            WriteKeyEntry(base + 1, entry.key);
            WriteAddress(base, 5, entry.bufferAddress);
            base[7] = ((entry.bufferMrKey & 0xFF) << 24) | (entry.length & 0xFFFFFF);
            base[8] = (kDptrStandard << 24) | ((entry.bufferMrKey >> 8) & 0xFFFFFF);
        }
        return out;
    }

    if (CarriesKeyList(sqe.opcode)) {
        if (sqe.replyByWrite) { out[0] |= (1U << 13); }
        VerifyBatchNumber(sqe.opcode, sqe.keys.size());
        const auto count = static_cast<std::uint16_t>(sqe.keys.size());
        out[8] = count * static_cast<std::uint32_t>(kKeyEntryBytes);
        out[9] = kDptrBatch << 24;
        out[10] = count | (sqe.opcode == Opcode::kExist && sqe.sc ? (1U << 16) : 0U);
        out.resize(kSqeDwords + static_cast<std::size_t>(count) * kKeyEntryDwords, 0);
        for (std::size_t index = 0; index < sqe.keys.size(); ++index) {
            WriteKeyEntry(out.data() + kSqeDwords + index * kKeyEntryDwords, sqe.keys[index]);
        }
        return out;
    }

    if (sqe.keys.size() != 1) throw InvalidField("single key expected");
    if (sqe.bufferLength == 0) throw InvalidField("buffer length is zero");
    if (sqe.opcode == Opcode::kStore) { WriteDtypeAndDspec(out.data(), sqe); }
    WriteAddress(out.data(), 6, sqe.bufferAddress);
    out[8] = ((sqe.bufferMrKey & 0xFF) << 24) | (sqe.bufferLength & 0xFFFFFF);
    out[9] = ((sqe.dptrType & 0xFF) << 24) | ((sqe.bufferMrKey >> 8) & 0xFFFFFF);
    out[10] = sqe.offset;
    out[11] = (sqe.lr ? (1U << 31) : 0U) | (sqe.length & 0xFFFFFF);
    WriteKeyEntry(out.data() + kSingleKeyDword, sqe.keys.front());
    return out;
}

void PublishCqe(std::uint32_t* flagBuffer, const Cqe& cqe)
{
    if (flagBuffer == nullptr) throw InvalidField("null flag buffer");
    flagBuffer[0] = cqe.head[0];
    flagBuffer[1] = cqe.head[1];
    flagBuffer[2] = cqe.head[2];
    for (std::size_t index = 0; index < cqe.result.size(); ++index) {
        flagBuffer[kCqeDwords + index] = cqe.result[index];
    }
    const std::uint32_t word =
        static_cast<std::uint32_t>(cqe.cid) | (static_cast<std::uint32_t>(cqe.status) << 17);
    __atomic_store_n(flagBuffer + 3, word, __ATOMIC_RELEASE);
}

CqeView DecodeCqe(const std::uint32_t* data, Opcode opcode, std::uint16_t batchNumber)
{
    if (data == nullptr) throw InvalidField("null completion");
    CqeView view;
    view.cid = static_cast<std::uint16_t>(data[3] & 0xFFFF);
    view.status = static_cast<std::uint16_t>((data[3] >> 17) & 0x7FFF);
    if (opcode == Opcode::kExist) {
        view.existingKeyNumber = static_cast<std::uint16_t>(data[0] & 0xFFFF);
    }
    if (CarriesBitResults(opcode)) {
        view.resultBuffer.resize(batchNumber);
        for (std::uint16_t index = 0; index < batchNumber; ++index) {
            view.resultBuffer[index] =
                static_cast<std::uint8_t>((data[kCqeDwords + index / 32] >> (index % 32)) & 0x1);
        }
    } else if (CarriesNibbleResults(opcode)) {
        view.resultBuffer.resize(batchNumber);
        for (std::uint16_t index = 0; index < batchNumber; ++index) {
            view.resultBuffer[index] = static_cast<std::uint8_t>(
                (data[kCqeDwords + index / 8] >> ((index % 8) * 4)) & 0xF);
        }
    }
    return view;
}

Dwords PackResultBits(const std::vector<bool>& bits)
{
    Dwords dwords((bits.size() + 31) / 32, 0);
    for (std::size_t index = 0; index < bits.size(); ++index) {
        if (bits[index]) { dwords[index / 32] |= (1U << (index % 32)); }
    }
    return dwords;
}

Dwords PackResultNibbles(const Bytes& values)
{
    Dwords dwords((values.size() + 7) / 8, 0);
    for (std::size_t index = 0; index < values.size(); ++index) {
        dwords[index / 8] |= (static_cast<std::uint32_t>(values[index] & 0xF) << ((index % 8) * 4));
    }
    return dwords;
}

namespace {

constexpr std::uint8_t kMagic[4] = {'K', 'V', 'I', 'O'};

void PutU32(Bytes& out, std::uint32_t value)
{
    for (int shift = 0; shift < 32; shift += 8) {
        out.push_back(static_cast<std::uint8_t>((value >> shift) & 0xFF));
    }
}

std::uint32_t GetU32(const std::uint8_t* data)
{
    return static_cast<std::uint32_t>(data[0]) | (static_cast<std::uint32_t>(data[1]) << 8) |
           (static_cast<std::uint32_t>(data[2]) << 16) |
           (static_cast<std::uint32_t>(data[3]) << 24);
}

}  // namespace

Bytes EncodeFrame(const IoFrame& frame)
{
    Bytes out;
    out.reserve(kFrameHeaderBytes + frame.segments.size() * kFrameSegmentBytes +
                frame.sqe.size() * 4 + frame.payload.size());
    out.insert(out.end(), std::begin(kMagic), std::end(kMagic));
    PutU32(out, frame.nodeId);
    PutU32(out, frame.cid);
    PutU32(out, static_cast<std::uint32_t>(frame.sqe.size()));
    PutU32(out, static_cast<std::uint32_t>(frame.payload.size()));
    PutU32(out, static_cast<std::uint32_t>(frame.segments.size()));
    for (const auto& segment : frame.segments) {
        PutU32(out, static_cast<std::uint32_t>(segment.address & 0xFFFFFFFFU));
        PutU32(out, static_cast<std::uint32_t>(segment.address >> 32));
        PutU32(out, segment.length);
        PutU32(out, segment.payloadOffset);
    }
    for (const auto dword : frame.sqe) { PutU32(out, dword); }
    out.insert(out.end(), frame.payload.begin(), frame.payload.end());
    return out;
}

IoFrame DecodeFrame(const std::uint8_t* data, std::size_t size)
{
    if (data == nullptr || size < kFrameHeaderBytes) {
        throw InvalidField("frame is shorter than its header");
    }
    for (std::size_t index = 0; index < 4; ++index) {
        if (data[index] != kMagic[index]) { throw InvalidField("frame magic mismatch"); }
    }
    IoFrame frame;
    frame.nodeId = GetU32(data + 4);
    frame.cid = static_cast<std::uint16_t>(GetU32(data + 8) & 0xFFFF);
    const auto dwords = GetU32(data + 12);
    const auto bytes = GetU32(data + 16);
    const auto segmentCount = GetU32(data + 20);
    const std::size_t segmentBytes = static_cast<std::size_t>(segmentCount) * kFrameSegmentBytes;
    const std::size_t expected = kFrameHeaderBytes + segmentBytes +
                                 static_cast<std::size_t>(dwords) * 4 +
                                 static_cast<std::size_t>(bytes);
    if (size != expected) { throw InvalidField("frame length does not match its header"); }

    const std::uint8_t* cursor = data + kFrameHeaderBytes;
    frame.segments.reserve(segmentCount);
    for (std::uint32_t index = 0; index < segmentCount; ++index) {
        IoSegment segment;
        segment.address = static_cast<std::uint64_t>(GetU32(cursor)) |
                          (static_cast<std::uint64_t>(GetU32(cursor + 4)) << 32);
        segment.length = GetU32(cursor + 8);
        segment.payloadOffset = GetU32(cursor + 12);
        frame.segments.push_back(segment);
        cursor += kFrameSegmentBytes;
    }
    frame.sqe.reserve(dwords);
    for (std::uint32_t index = 0; index < dwords; ++index) {
        frame.sqe.push_back(GetU32(cursor));
        cursor += 4;
    }
    frame.payload.assign(cursor, cursor + bytes);
    return frame;
}

AddressResolver MakeFrameResolver(const IoFrame& frame)
{
    return [&frame](std::uint64_t address, std::size_t length) -> std::uint8_t* {
        for (const auto& segment : frame.segments) {
            if (address < segment.address) { continue; }
            const auto offset = address - segment.address;
            if (offset > segment.length || length > segment.length - offset) { continue; }
            const auto start = static_cast<std::size_t>(segment.payloadOffset) + offset;
            if (start + length > frame.payload.size()) { return nullptr; }
            return const_cast<std::uint8_t*>(frame.payload.data()) + start;
        }
        return nullptr;
    };
}

}  // namespace sim::io
