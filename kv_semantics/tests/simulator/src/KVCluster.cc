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

#include "KVCluster.h"
#include <arpa/inet.h>
#include <cmath>
#include <set>
#include "detail/AgentCommand.h"
#include "detail/CephAdminAdapter.h"
#include "detail/Process.h"

namespace ucm::kv::simulator {
namespace {
uint32_t firstAddress(const std::string& ip)
{
    in_addr addr{};
    if (inet_pton(AF_INET, ip.c_str(), &addr) != 1 || (ntohl(addr.s_addr) >> 24) != 127)
        throw std::invalid_argument("A loopback IPv4 address is required");
    return ntohl(addr.s_addr);
}

}  // namespace
KVCluster::KVCluster(KVClusterConfig options) : config(std::move(options))
{
    firstAddress(config.firstNodeIp);
    if (config.port <= 0 || config.port > 65535 || !config.heartbeat)
        throw std::invalid_argument("Invalid port or heartbeat");
    for (double seconds : {config.command, config.startup, config.request, config.shutdown,
                           config.convergence, config.poll})
        if (!std::isfinite(seconds) || seconds < 0.001 || seconds > 86400)
            throw std::invalid_argument("Invalid timeout");
    config.agentLibrary = std::filesystem::canonical(config.agentLibrary);
    directory = std::make_unique<detail::Directory>();
}

KVCluster::~KVCluster() = default;

detail::CephAdminAdapter& KVCluster::Admin()
{
    if (!admin)
        admin = std::make_unique<detail::CephAdminAdapter>(directory->path, config.command,
                                                           config.shutdown);
    return *admin;
}

KVNode& KVCluster::AddNode()
{
    auto base = firstAddress(config.firstNodeIp);
    if (base + nextNode >= 0x7fffffff) throw std::out_of_range("Loopback range exhausted");
    in_addr addr{htonl(base + nextNode)};
    char ip[INET_ADDRSTRLEN];
    if (!inet_ntop(AF_INET, &addr, ip, sizeof ip)) throw std::runtime_error("Invalid node IP");
    auto node = std::unique_ptr<KVNode>(new KVNode(*this, nextNode, ip));
    auto& result = *nodes.emplace(nextNode, std::move(node)).first->second;
    ++nextNode;
    return result;
}

void KVCluster::RemoveNode(int id)
{
    auto& node = GetNode(id);
    if (node.IsRunning())
        node.MarkOut();
    else if (!node.key.empty())
        throw std::logic_error("Restart registered node before removal");
    nodes.erase(id);
}

void KVCluster::Start()
{
    std::vector<KVNode*> started;
    try {
        for (auto& [id, node] : nodes) {
            if (node->IsRunning()) continue;
            node->Start();
            started.push_back(node.get());
        }
    } catch (...) {
        for (auto* node : started) node->Stop();
        throw;
    }
}

void KVCluster::Stop()
{
    for (auto& [id, node] : nodes) node->Stop();
}
detail::Process& KVCluster::Manager() const
{
    for (auto& [id, node] : nodes)
        if (node->IsRunning()) return node->Worker();
    throw std::logic_error("No running Agent");
}
namespace {
std::string name(std::string_view value)
{
    if (value.empty() || value.size() > UINT32_MAX || value.find('\0') != value.npos)
        throw std::invalid_argument("Invalid resource name");
    return std::string(value);
}

}  // namespace

void KVCluster::PoolCommand(std::string_view action, std::string_view pool,
                            const std::vector<int>& ids)
{
    if (ids.empty() || std::set<int>(ids.begin(), ids.end()).size() != ids.size())
        throw std::invalid_argument("Expected distinct node IDs");
    for (int id : ids) GetNode(id);
    detail::Json request;
    request[detail::cmd::Op] = std::string(action);
    request["pool"] = name(pool);
    request["ids"] = ids;
    Manager().call(request, config.request);
}

void KVCluster::NamespaceCommand(std::string_view action, std::string_view pool,
                                 std::string_view ns)
{
    detail::Json request;
    request[detail::cmd::Op] = std::string(action);
    request["pool"] = name(pool);
    request["ns"] = name(ns);
    Manager().call(request, config.request);
}

void KVCluster::CreatePool(std::string_view pool, const std::vector<int>& ids)
{
    PoolCommand(detail::cmd::CreatePool, pool, ids);
}

void KVCluster::DeletePool(std::string_view pool, const std::vector<int>& ids)
{
    PoolCommand(detail::cmd::DeletePool, pool, ids);
}

void KVCluster::CreateNamespace(std::string_view pool, std::string_view ns)
{
    NamespaceCommand(detail::cmd::CreateNamespace, pool, ns);
}

void KVCluster::DeleteNamespace(std::string_view pool, std::string_view ns)
{
    NamespaceCommand(detail::cmd::DeleteNamespace, pool, ns);
}

}  // namespace ucm::kv::simulator
