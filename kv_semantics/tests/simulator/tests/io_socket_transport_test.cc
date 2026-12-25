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

// The socket transport of the provider interface, driven by hand against a node
// process: a request travels as a frame, Send never waits for its answer, and
// PollCompletion writes the returned bytes into client memory and publishes the
// completion where the client polls for it.

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <gtest/gtest.h>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include "adapter/SocketTransProvider.h"
#include "detail/IoData.h"
#include "detail/IoWire.h"
#include "detail/MemoryIoBackend.h"
#include "detail/Process.h"
#include "io_frame_client.h"

namespace {
using namespace ucm::kv::simulator;
namespace cmd = detail::iocmd;
namespace io = ucm::kv::simulator::io;
namespace client = ucm::kv::simulator::tests;
using adapter::SocketTransProvider;
using client::NodeProcess;

constexpr std::size_t kValueSize = 512;
constexpr int kCompletionWaitMs = 5000;

const auto kImages = io::NamespaceId("images");

class SocketTransportTest : public testing::Test {
protected:
    // A provider with one registered region and one channel per call.
    struct Client {
        explicit Client(std::uint32_t nodeId) : provider(nodeId)
        {
            buffer.assign(kValueSize, 0);
            const ::kv::TransProvider::RegisterMemoryDesc region{
                ::kv::TransProvider::MemType::MEM_HOST,
                reinterpret_cast<std::uintptr_t>(buffer.data()), buffer.size()};
            if (!provider.RegisterMemory({region}, regions).ok()) {
                throw std::runtime_error("cannot register the client memory");
            }
        }

        std::uint64_t Address() const { return reinterpret_cast<std::uint64_t>(buffer.data()); }

        // Fills the registered region without moving it: the provider holds its
        // address.
        void Fill(const std::vector<std::uint8_t>& bytes)
        {
            std::copy(bytes.begin(), bytes.end(), buffer.begin());
        }

        // One request on one channel. Send only posts it.
        ::kv::Status Send(std::size_t channel, const io::Sqe& sqe)
        {
            const auto dwords = io::EncodeSqe(sqe);
            sent = dwords;
            flag.assign(io::kCqeDwords + 2, 0);
            return provider
                .Send(
                    {
                        {handles[channel], sent.data(), flag.data(),
                         sent.size() * sizeof(std::uint32_t), sqe.cid}
            },
                    0, 0)
                .front();
        }

        // The completion as the client reads it, once the provider published it.
        bool Completed(std::uint16_t cid, io::Opcode opcode, io::CqeView& view,
                       int waitMs = kCompletionWaitMs)
        {
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::milliseconds(waitMs);
            while (std::chrono::steady_clock::now() < deadline) {
                provider.PollCompletion();
                view = io::DecodeCqe(flag.data(), opcode, 0);
                if (view.cid == cid) { return true; }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            return false;
        }

        SocketTransProvider provider;
        std::vector<std::uint8_t> buffer;
        std::vector<::kv::MRHandle> regions;
        std::vector<::kv::TransProvider::ConnectionHandle> handles;
        std::vector<std::uint32_t> sent;
        std::vector<std::uint32_t> flag;
    };

    io::Sqe Single(io::Opcode opcode, std::uint16_t cid, const io::Key& key,
                   const Client& client) const
    {
        io::Sqe sqe;
        sqe.cid = cid;
        sqe.opcode = opcode;
        sqe.namespaceId = kImages;
        sqe.bufferAddress = client.Address();
        sqe.bufferLength = static_cast<std::uint32_t>(kValueSize);
        sqe.length = static_cast<std::uint32_t>(kValueSize);
        sqe.keys.push_back(key);
        return sqe;
    }

    detail::Directory directory;
};

TEST_F(SocketTransportTest, RoundTripThroughTheNodeProcess)
{
    NodeProcess node(directory, 1, "127.20.5.11");
    node.Command(cmd::SetNamespaces, {
                                         {"namespaces", {"images"}}
    });
    Client client(node.Id());
    ASSERT_TRUE(client.provider
                    .CreateConnection("127.0.0.1", node.Endpoint().ip, node.Endpoint().port, 1,
                                      2000, client.handles)
                    .ok());
    ASSERT_EQ(client.handles.size(), 1u);

    const auto key = io::MakeKey(1);
    const auto value = io::MakeValue(key, kValueSize);
    client.Fill(value);
    ASSERT_TRUE(client.Send(0, Single(io::Opcode::kStore, 7, key, client)).ok());

    io::CqeView view;
    ASSERT_TRUE(client.Completed(7, io::Opcode::kStore, view));
    EXPECT_EQ(view.status, io::kStatusOk);

    // The device read the bytes out of client memory through the frame.
    client.Fill(std::vector<std::uint8_t>(kValueSize, 0));
    ASSERT_TRUE(client.Send(0, Single(io::Opcode::kRetrieve, 8, key, client)).ok());
    ASSERT_TRUE(client.Completed(8, io::Opcode::kRetrieve, view));
    EXPECT_EQ(view.status, io::kStatusOk);
    // And wrote them back into it.
    EXPECT_EQ(client.buffer, value);
    EXPECT_EQ(node.Command(cmd::Status).at("entries"), 1u);
}

TEST_F(SocketTransportTest, EveryChannelIsItsOwnConnection)
{
    NodeProcess node(directory, 2, "127.20.5.12");
    node.Command(cmd::SetNamespaces, {
                                         {"namespaces", {"images"}}
    });
    Client client(node.Id());
    ASSERT_TRUE(client.provider
                    .CreateConnection("127.0.0.1", node.Endpoint().ip, node.Endpoint().port, 2,
                                      2000, client.handles)
                    .ok());
    ASSERT_EQ(client.handles.size(), 2u);

    // Both channels of the node serve requests, one after the other.
    const auto first = io::MakeKey(2);
    const auto second = io::MakeKey(3);
    client.Fill(io::MakeValue(first, kValueSize));
    ASSERT_TRUE(client.Send(0, Single(io::Opcode::kStore, 11, first, client)).ok());
    io::CqeView view;
    ASSERT_TRUE(client.Completed(11, io::Opcode::kStore, view));
    EXPECT_EQ(view.status, io::kStatusOk);

    client.Fill(io::MakeValue(second, kValueSize));
    ASSERT_TRUE(client.Send(1, Single(io::Opcode::kStore, 12, second, client)).ok());
    ASSERT_TRUE(client.Completed(12, io::Opcode::kStore, view));
    EXPECT_EQ(view.status, io::kStatusOk);
    EXPECT_EQ(node.Command(cmd::Status).at("entries"), 2u);

    // Closing one channel leaves the other one usable.
    ASSERT_TRUE(client.provider.DeleteConnections({client.handles[0]}).front().ok());
    client.Fill(std::vector<std::uint8_t>(kValueSize, 0));
    ASSERT_TRUE(client.Send(1, Single(io::Opcode::kRetrieve, 13, second, client)).ok());
    ASSERT_TRUE(client.Completed(13, io::Opcode::kRetrieve, view));
    EXPECT_EQ(view.status, io::kStatusOk);
    EXPECT_EQ(client.buffer, io::MakeValue(second, kValueSize));
}

TEST_F(SocketTransportTest, UnreachableNodeFailsTheConnection)
{
    io::Endpoint endpoint;
    {
        NodeProcess node(directory, 3, "127.20.5.13");
        endpoint = node.Endpoint();
    }
    // The node process is gone, so nothing answers on its data port.
    Client client(3);
    EXPECT_FALSE(
        client.provider
            .CreateConnection("127.0.0.1", endpoint.ip, endpoint.port, 1, 200, client.handles)
            .ok());
    EXPECT_TRUE(client.handles.empty());
}

TEST_F(SocketTransportTest, DroppedCompletionLeavesTheRequestWithoutOne)
{
    NodeProcess node(directory, 4, "127.20.5.14");
    node.Command(cmd::SetNamespaces, {
                                         {"namespaces", {"images"}}
    });
    node.Command(cmd::SetDropCompletions, {
                                              {"drop", true}
    });
    Client client(node.Id());
    ASSERT_TRUE(client.provider
                    .CreateConnection("127.0.0.1", node.Endpoint().ip, node.Endpoint().port, 1,
                                      2000, client.handles)
                    .ok());

    const auto key = io::MakeKey(4);
    client.Fill(io::MakeValue(key, kValueSize));
    ASSERT_TRUE(client.Send(0, Single(io::Opcode::kStore, 21, key, client)).ok());
    io::CqeView view;
    // Send never waits and the node answers nothing, which the client sees as a
    // timeout on its own deadline.
    EXPECT_FALSE(client.Completed(21, io::Opcode::kStore, view, 500));
}

TEST_F(SocketTransportTest, SlowNodeDoesNotBlockThePosting)
{
    NodeProcess node(directory, 5, "127.20.5.15");
    node.Command(cmd::SetNamespaces, {
                                         {"namespaces", {"images"}}
    });
    node.Command(cmd::SetDelay, {
                                    {"ms", 200}
    });
    Client client(node.Id());
    ASSERT_TRUE(client.provider
                    .CreateConnection("127.0.0.1", node.Endpoint().ip, node.Endpoint().port, 1,
                                      2000, client.handles)
                    .ok());

    const auto key = io::MakeKey(5);
    client.Fill(io::MakeValue(key, kValueSize));
    const auto start = std::chrono::steady_clock::now();
    ASSERT_TRUE(client.Send(0, Single(io::Opcode::kStore, 31, key, client)).ok());
    const auto posted = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::steady_clock::now() - start)
                            .count();
    EXPECT_LT(posted, 200);

    io::CqeView view;
    ASSERT_TRUE(client.Completed(31, io::Opcode::kStore, view));
    EXPECT_EQ(view.status, io::kStatusOk);
}

}  // namespace
