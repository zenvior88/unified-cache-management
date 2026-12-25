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

#include "detail/IoData.h"

namespace ucm::kv::simulator::io {
namespace {

constexpr std::uint32_t kPrime1 = 2654435761U;
constexpr std::uint32_t kPrime2 = 2246822519U;
constexpr std::uint32_t kPrime3 = 3266489917U;
constexpr std::uint32_t kPrime4 = 668265263U;
constexpr std::uint32_t kPrime5 = 374761393U;

std::uint32_t RotateLeft(std::uint32_t value, int bits)
{
    return (value << bits) | (value >> (32 - bits));
}

std::uint32_t ReadLittle32(const std::uint8_t* data)
{
    return static_cast<std::uint32_t>(data[0]) | (static_cast<std::uint32_t>(data[1]) << 8) |
           (static_cast<std::uint32_t>(data[2]) << 16) |
           (static_cast<std::uint32_t>(data[3]) << 24);
}

}  // namespace

std::uint32_t Xxh32(const std::uint8_t* data, std::size_t length, std::uint32_t seed)
{
    const std::uint8_t* cursor = data;
    const std::uint8_t* end = data + length;
    std::uint32_t hash = 0;

    if (length >= 16) {
        std::uint32_t first = seed + kPrime1 + kPrime2;
        std::uint32_t second = seed + kPrime2;
        std::uint32_t third = seed;
        std::uint32_t fourth = seed - kPrime1;
        const std::uint8_t* limit = end - 16;
        do {
            first = RotateLeft(first + ReadLittle32(cursor) * kPrime2, 13) * kPrime1;
            cursor += 4;
            second = RotateLeft(second + ReadLittle32(cursor) * kPrime2, 13) * kPrime1;
            cursor += 4;
            third = RotateLeft(third + ReadLittle32(cursor) * kPrime2, 13) * kPrime1;
            cursor += 4;
            fourth = RotateLeft(fourth + ReadLittle32(cursor) * kPrime2, 13) * kPrime1;
            cursor += 4;
        } while (cursor <= limit);
        hash = RotateLeft(first, 1) + RotateLeft(second, 7) + RotateLeft(third, 12) +
               RotateLeft(fourth, 18);
    } else {
        hash = seed + kPrime5;
    }

    hash += static_cast<std::uint32_t>(length);
    while (cursor + 4 <= end) {
        hash = RotateLeft(hash + ReadLittle32(cursor) * kPrime3, 17) * kPrime4;
        cursor += 4;
    }
    while (cursor < end) {
        hash = RotateLeft(hash + static_cast<std::uint32_t>(*cursor) * kPrime5, 11) * kPrime1;
        ++cursor;
    }

    hash ^= hash >> 15;
    hash *= kPrime2;
    hash ^= hash >> 13;
    hash *= kPrime3;
    hash ^= hash >> 16;
    return hash;
}

std::uint32_t NamespaceId(std::string_view name)
{
    return Xxh32(reinterpret_cast<const std::uint8_t*>(name.data()), name.size(), kNamespaceIdSeed);
}

}  // namespace ucm::kv::simulator::io
