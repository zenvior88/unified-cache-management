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

#include "detail/IoStore.h"
#include <algorithm>
#include <cstring>
#include <fstream>
#include <iterator>
#include <string>
#include <system_error>
#include <utility>

namespace sim::io {
namespace {

std::string KeyFileName(const Key& key)
{
    static const char digits[] = "0123456789abcdef";
    std::string name;
    name.reserve(key.size() * 2 + 4);
    for (const auto byte : key) {
        name.push_back(digits[byte >> 4]);
        name.push_back(digits[byte & 0xF]);
    }
    name += ".bin";
    return name;
}

}  // namespace

void IoStore::Record(RequestRecord record) { requests_.push_back(record); }

MemoryIoStore::MemoryIoStore(std::size_t maxObjectBytes) : maxObjectBytes_(maxObjectBytes) {}

StoreResult MemoryIoStore::Put(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                               Bytes value)
{
    if (value.size() > maxObjectBytes_) { return StoreResult::kTooLarge; }
    data_[Slot{node, namespaceId, key}] = std::move(value);
    return StoreResult::kOk;
}

StoreResult MemoryIoStore::PutAt(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                                 std::uint32_t offset, const std::uint8_t* data, std::size_t length)
{
    const std::uint64_t end = static_cast<std::uint64_t>(offset) + length;
    if (end > maxObjectBytes_) { return StoreResult::kTooLarge; }
    auto& value = data_[Slot{node, namespaceId, key}];
    if (value.size() < end) { value.resize(static_cast<std::size_t>(end), 0); }
    std::copy(data, data + length, value.begin() + static_cast<std::ptrdiff_t>(offset));
    return StoreResult::kOk;
}

StoreResult MemoryIoStore::Get(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                               Bytes& out) const
{
    const auto it = data_.find(Slot{node, namespaceId, key});
    if (it == data_.end()) { return StoreResult::kNotFound; }
    out = it->second;
    return StoreResult::kOk;
}

StoreResult MemoryIoStore::GetAt(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                                 std::uint32_t offset, std::size_t length, std::uint8_t* out) const
{
    const auto it = data_.find(Slot{node, namespaceId, key});
    if (it == data_.end()) { return StoreResult::kNotFound; }
    const auto& value = it->second;
    const auto start = static_cast<std::size_t>(offset);
    std::memset(out, 0, length);
    if (start < value.size()) {
        std::memcpy(out, value.data() + start, std::min(length, value.size() - start));
    }
    return StoreResult::kOk;
}

StoreResult MemoryIoStore::Erase(std::uint32_t node, std::uint32_t namespaceId, const Key& key)
{
    data_.erase(Slot{node, namespaceId, key});
    return StoreResult::kOk;
}

bool MemoryIoStore::Contains(std::uint32_t node, std::uint32_t namespaceId, const Key& key) const
{
    return data_.count(Slot{node, namespaceId, key}) != 0;
}

std::size_t MemoryIoStore::CountForNode(std::uint32_t node) const
{
    std::size_t count = 0;
    for (const auto& entry : data_) {
        if (std::get<0>(entry.first) == node) { ++count; }
    }
    return count;
}

FileIoStore::FileIoStore(std::filesystem::path root) : root_(std::move(root)) {}

std::filesystem::path FileIoStore::NodePath(std::uint32_t node) const
{
    return root_ / ("node-" + std::to_string(node));
}

std::filesystem::path FileIoStore::ObjectPath(std::uint32_t node, std::uint32_t namespaceId,
                                              const Key& key) const
{
    return NodePath(node) / std::to_string(namespaceId) / KeyFileName(key);
}

StoreResult FileIoStore::Put(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                             Bytes value)
{
    const auto path = ObjectPath(node, namespaceId, key);
    std::error_code error;
    std::filesystem::create_directories(path.parent_path(), error);
    if (error) { return StoreResult::kWriteFailed; }
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    output.write(reinterpret_cast<const char*>(value.data()),
                 static_cast<std::streamsize>(value.size()));
    output.flush();
    output.close();
    return output.good() ? StoreResult::kOk : StoreResult::kWriteFailed;
}

StoreResult FileIoStore::PutAt(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                               std::uint32_t offset, const std::uint8_t* data, std::size_t length)
{
    const auto path = ObjectPath(node, namespaceId, key);
    std::error_code error;
    std::filesystem::create_directories(path.parent_path(), error);
    if (error) { return StoreResult::kWriteFailed; }
    std::fstream output(path, std::ios::binary | std::ios::in | std::ios::out);
    if (!output) {
        std::ofstream create(path, std::ios::binary);
        create.close();
        output.open(path, std::ios::binary | std::ios::in | std::ios::out);
    }
    if (!output) { return StoreResult::kWriteFailed; }
    output.seekp(static_cast<std::streamoff>(offset), std::ios::beg);
    output.write(reinterpret_cast<const char*>(data), static_cast<std::streamsize>(length));
    output.flush();
    output.close();
    return output.good() ? StoreResult::kOk : StoreResult::kWriteFailed;
}

StoreResult FileIoStore::Get(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                             Bytes& out) const
{
    const auto path = ObjectPath(node, namespaceId, key);
    std::error_code error;
    if (!std::filesystem::exists(path, error)) { return StoreResult::kNotFound; }
    std::ifstream input(path, std::ios::binary);
    if (!input) { return StoreResult::kReadFailed; }
    out.assign(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
    return input.bad() ? StoreResult::kReadFailed : StoreResult::kOk;
}

StoreResult FileIoStore::GetAt(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                               std::uint32_t offset, std::size_t length, std::uint8_t* out) const
{
    const auto path = ObjectPath(node, namespaceId, key);
    std::error_code error;
    if (!std::filesystem::exists(path, error)) { return StoreResult::kNotFound; }
    std::ifstream input(path, std::ios::binary);
    if (!input) { return StoreResult::kReadFailed; }
    std::memset(out, 0, length);
    input.seekg(static_cast<std::streamoff>(offset), std::ios::beg);
    if (input) { input.read(reinterpret_cast<char*>(out), static_cast<std::streamsize>(length)); }
    return input.bad() ? StoreResult::kReadFailed : StoreResult::kOk;
}

StoreResult FileIoStore::Erase(std::uint32_t node, std::uint32_t namespaceId, const Key& key)
{
    std::error_code error;
    std::filesystem::remove(ObjectPath(node, namespaceId, key), error);
    return error ? StoreResult::kWriteFailed : StoreResult::kOk;
}

bool FileIoStore::Contains(std::uint32_t node, std::uint32_t namespaceId, const Key& key) const
{
    std::error_code error;
    return std::filesystem::exists(ObjectPath(node, namespaceId, key), error);
}

std::size_t FileIoStore::CountForNode(std::uint32_t node) const
{
    std::error_code error;
    std::size_t count = 0;
    std::filesystem::directory_iterator namespaces(NodePath(node), error);
    const std::filesystem::directory_iterator end;
    while (!error && namespaces != end) {
        std::error_code typeError;
        if (namespaces->is_directory(typeError)) {
            std::filesystem::directory_iterator objects(namespaces->path(), typeError);
            while (!typeError && objects != end) {
                std::error_code fileError;
                if (objects->is_regular_file(fileError)) { ++count; }
                objects.increment(fileError);
            }
        }
        namespaces.increment(error);
    }
    return count;
}

}  // namespace sim::io
