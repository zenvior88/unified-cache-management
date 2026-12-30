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
#include <algorithm>
#include <arpa/inet.h>
#include <cmath>
#include <deque>
#include <fstream>
#include <future>
#include <iostream>
#include <set>
#include "detail/AgentCommand.h"
#include "detail/CephAdminAdapter.h"
#include "detail/Process.h"

namespace sim {
namespace {
uint32_t ParseLoopbackAddress(const std::string& ip)
{
    in_addr addr{};
    if (inet_pton(AF_INET, ip.c_str(), &addr) != 1 || (ntohl(addr.s_addr) >> 24) != 127)
        throw std::invalid_argument("A loopback IPv4 address is required");
    return ntohl(addr.s_addr);
}

}  // namespace
KVCluster::KVCluster(KVClusterConfig options) : config(std::move(options))
{
    ParseLoopbackAddress(config.first_node_ip);
    if (config.port <= 0 || config.port > 65535 || !config.heartbeat_interval)
        throw std::invalid_argument("Invalid port or heartbeat");
    for (double seconds :
         {config.command_timeout, config.startup_timeout, config.request_timeout,
          config.shutdown_timeout, config.convergence_timeout, config.poll_interval})
        if (!std::isfinite(seconds) || seconds < 0.001 || seconds > 86400)
            throw std::invalid_argument("Invalid timeout");
    config.agent_library = std::filesystem::canonical(config.agent_library);
    directory = std::make_unique<detail::Directory>();
}

KVCluster::~KVCluster() = default;

detail::CephAdminAdapter& KVCluster::Admin()
{
    if (!admin)
        admin = std::make_unique<detail::CephAdminAdapter>(directory->path, config.command_timeout,
                                                           config.shutdown_timeout);
    return *admin;
}

KVNode& KVCluster::AddNode()
{
    auto base = ParseLoopbackAddress(config.first_node_ip);
    if (base + nextNode >= 0x7fffffff) throw std::out_of_range("Loopback range exhausted");
    in_addr addr{htonl(base + nextNode)};
    char ip[INET_ADDRSTRLEN];
    if (!inet_ntop(AF_INET, &addr, ip, sizeof ip)) throw std::runtime_error("Invalid node IP");
    auto node = std::unique_ptr<KVNode>(new KVNode(*this, nextNode, ip));
    auto& result = *nodes.emplace(nextNode, std::move(node)).first->second;
    ++nextNode;
    return result;
}

std::vector<int> KVCluster::NodeIds() const
{
    std::vector<int> ids;
    for (const auto& entry : nodes) ids.push_back(entry.first);
    return ids;
}

void KVCluster::RemoveNode(int id)
{
    for (const auto& group : groups)
        for (const auto& [pool, spec] : group->pools)
            if (std::find(spec.node_ids.begin(), spec.node_ids.end(), id) != spec.node_ids.end())
                throw std::logic_error("Delete the pool before removing a member");
    auto& node = GetNode(id);
    if (node.IsRunning())
        node.MarkOut();
    else if (!node.key.empty())
        throw std::logic_error("Restart registered node before removal");
    nodes.erase(id);
}

// Allocate identities and fork workers before concurrent membership calls.
void KVCluster::PrepareNodes()
{
    for (auto& [id, node] : nodes)
        if (!node->IsRunning()) node->StartNode(false);
}

void KVCluster::PrepareScaleNodes(bool markIn)
{
    // Reserve IDs in order, overlapping registration with previous workers' startup.
    const auto start = std::chrono::steady_clock::now();
    std::deque<std::future<void>> pending;
    std::vector<KVNode*> started;
    Admin();
    for (auto& [id, node] : nodes) {
        if (node->IsRunning()) continue;
        if (pending.size() == 8) {
            pending.front().get();
            pending.pop_front();
        }
        // PR_SET_PDEATHSIG ties each worker to its spawning thread, so fork here.
        auto child = node->LaunchAgent();
        pending.push_back(std::async(std::launch::async, &KVNode::RegisterAgent, node.get(),
                                     std::move(child), markIn));
        started.push_back(node.get());
    }
    for (auto& task : pending) task.get();
    for (auto* node : started) node->StartDataPlane();
    const auto count = started.size();
    const auto elapsed = std::chrono::steady_clock::now() - start;
    if (count > 0)
        std::cout << "scale-setup nodes=" << count << " in=" << markIn
                  << " seconds=" << std::chrono::duration<double>(elapsed).count() << std::endl;
}

void KVCluster::ReportCrushUpdates()
{
    for (const auto& [id, node] : nodes) {
        const auto name = "node-" + std::to_string(id);
        std::ifstream log(directory->path / name / (name + ".log"));
        if (!log) continue;
        const auto end = log.seekg(0, std::ios::end).tellg();
        log.seekg(logOffsets[id]);
        logOffsets[id] = end;
        std::string line;
        while (std::getline(log, line))
            if (line.rfind("scale-crush ", 0) == 0)
                std::cout << "worker=" << id << " " << line << '\n';
    }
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
        for (auto& group : groups) group->Activate();
    } catch (...) {
        for (auto* node : started) node->Stop();
        throw;
    }
}

void KVCluster::Stop()
{
    for (auto& [id, node] : nodes) node->Stop();
}
detail::Process& KVGroup::Manager(const Pool& pool) const
{
    for (int id : pool.node_ids) {
        auto& node = cluster.GetNode(id);
        if (node.IsRunning()) return node.Agent();
    }
    throw std::logic_error("No running Agent");
}
namespace {
std::string CheckedName(std::string_view value)
{
    if (value.empty() || value.size() > UINT32_MAX || value.find('\0') != value.npos)
        throw std::invalid_argument("Invalid resource name");
    return std::string(value);
}

}  // namespace

void KVGroup::SetPoolActive(std::string_view name, bool active)
{
    auto& pool = pools.at(CheckedName(name));
    if (pool.active == active) return;
    if (pool.namespacesActive) throw std::logic_error("Remove namespaces before the pool");
    const auto op = active ? detail::cmd::CreatePool : detail::cmd::DeletePool;
    detail::Json request;
    request[detail::cmd::Op] = std::string(op);
    request["pool"] = PoolName(name);
    request["ids"] = pool.node_ids;
    Manager(pool).call(request, cluster.config.request_timeout);
    pool.active = active;
}

void KVGroup::SetNamespacesActive(std::string_view name, bool active)
{
    auto& pool = pools.at(CheckedName(name));
    if (pool.namespaces.empty() || pool.namespacesActive == active) return;
    if (!pool.active) throw std::logic_error("Activate the pool before its namespaces");
    const auto op = active ? detail::cmd::CreateNamespace : detail::cmd::DeleteNamespace;
    auto& worker = Manager(pool);
    detail::Json request;
    request[detail::cmd::Op] = std::string(op);
    request["pool"] = PoolName(name);
    for (const auto& ns : pool.namespaces) {
        request["ns"] = ns;
        worker.call(request, cluster.config.request_timeout);
    }
    pool.namespacesActive = active;
}

KVGroup& KVCluster::AddGroup()
{
    groups.push_back(std::unique_ptr<KVGroup>(new KVGroup(*this, groups.size())));
    return *groups.back();
}

void KVGroup::CreatePool(std::string_view pool_name, int node_count,
                         const std::vector<std::string>& namespaces)
{
    const auto pool_key = CheckedName(pool_name);
    if (node_count <= 0 || pools.count(pool_key))
        throw std::invalid_argument("Invalid pool size or duplicate pool");
    Pool pool;
    for (const auto& ns : namespaces) {
        if (!pool.namespaces.insert(CheckedName(ns)).second)
            throw std::invalid_argument("Duplicate namespace");
        for (const auto& [other, spec] : pools)
            if (spec.namespaces.count(ns))
                throw std::invalid_argument("Namespace already in group");
    }
    for (const auto& group : cluster.groups) {
        auto matching_pool = group->pools.find(pool_key);
        if (matching_pool != group->pools.end() &&
            matching_pool->second.namespaces != pool.namespaces)
            throw std::invalid_argument("Same pool name requires matching namespaces");
    }

    // Allocate members exclusively to this pool, before any live MON operations.
    try {
        pool.node_ids.reserve(node_count);
        for (int i = 0; i < node_count; ++i) {
            auto& node = cluster.AddNode();
            pool.node_ids.push_back(node.Id());
            node.pool = PoolName(pool_key);
            node.namespaces = namespaces;
        }
        pools.emplace(pool_key, std::move(pool));
    } catch (...) {
        for (int id : pool.node_ids) cluster.nodes.erase(id);
        throw;
    }
}

void KVGroup::Activate()
{
    for (const auto& [name, pool] : pools) {
        SetPoolActive(name, true);
        SetNamespacesActive(name, true);
    }
}

void KVGroup::DeletePool(std::string_view pool_name)
{
    const auto pool_key = CheckedName(pool_name);
    auto& pool = pools.at(pool_key);
    SetNamespacesActive(pool_key, false);
    SetPoolActive(pool_key, false);
    auto node_ids = std::move(pool.node_ids);
    pools.erase(pool_key);
    for (int id : node_ids) cluster.RemoveNode(id);
}

}  // namespace sim
