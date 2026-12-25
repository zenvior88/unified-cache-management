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
#include <string_view>
#include <vector>
#include "detail/IoWire.h"

namespace ucm::kv::simulator::io {

// Deterministic sample data for the data-plane stub. A test can recompute every
// byte, so preloaded content stays reproducible without fixtures.

// The index in the first four bytes, then a fixed pattern. Never all zeros,
// which the protocol rejects.
inline Key MakeKey(std::uint32_t index)
{
    Key key{};
    key[0] = static_cast<std::uint8_t>(index & 0xFF);
    key[1] = static_cast<std::uint8_t>((index >> 8) & 0xFF);
    key[2] = static_cast<std::uint8_t>((index >> 16) & 0xFF);
    key[3] = static_cast<std::uint8_t>((index >> 24) & 0xFF);
    for (std::size_t position = 4; position < key.size(); ++position) {
        key[position] = static_cast<std::uint8_t>(index + position * 31);
    }
    return key;
}

// Bytes derived from the key, so the same key always yields the same value.
inline std::vector<std::uint8_t> MakeValue(const Key& key, std::size_t length)
{
    std::uint32_t state = 2166136261U;
    for (const auto byte : key) {
        state ^= byte;
        state *= 16777619U;
    }
    std::vector<std::uint8_t> value(length);
    for (std::size_t position = 0; position < length; ++position) {
        state ^= static_cast<std::uint32_t>(position);
        state *= 16777619U;
        value[position] = static_cast<std::uint8_t>((state >> 16) & 0xFF);
    }
    return value;
}

// Seed the client and the view layer use to derive a namespace id from a name.
inline constexpr std::uint32_t kNamespaceIdSeed = 5381;

// Namespace id of a name, matching what the client puts into the request. The
// contract test compares it with the production key resolver.
std::uint32_t NamespaceId(std::string_view name);

// XXH32, so the id above can be computed without the production sources.
std::uint32_t Xxh32(const std::uint8_t* data, std::size_t length, std::uint32_t seed);

}  // namespace ucm::kv::simulator::io
