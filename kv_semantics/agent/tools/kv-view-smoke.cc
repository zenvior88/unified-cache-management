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
 */
// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include <algorithm>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <map>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>
#include "KVClientAgent.h"

namespace {
volatile std::sig_atomic_t stop_requested = 0;
void stop(int) { stop_requested = 1; }

struct Options {
    agent::KVClientAgentConfig config;
    std::string_view ns;
    const char* log_dir = nullptr;
    int runtime = 0;
    int print_interval_ms = 250;
    bool require_change = false;
    std::vector<std::pair<int32_t, std::string>> expected_ips;
};

bool parse_options(int argc, char** argv, Options& opts)
{
    for (int i = 1; i < argc; ++i) {
        const std::string_view key = argv[i];
        if (key == "--require-change") {
            opts.require_change = true;
            continue;
        }
        if (++i == argc || std::string_view(argv[i]).empty()) { return false; }
        const std::string_view value = argv[i];
        if (key == "--dpu-seeds") {
            opts.config.dpu_seed_addrs = value;
        } else if (key == "--expected-fsid") {
            opts.config.expected_fsid = value;
        } else if (key == "--expect-ip") {
            const auto sep = value.find('=');
            if (sep == value.npos || sep + 1 == value.size()) { return false; }
            int32_t id;
            const auto end = value.data() + sep;
            const auto [ptr, ec] = std::from_chars(value.data(), end, id);
            if (ec != std::errc{} || ptr != end || id < 0) { return false; }
            opts.expected_ips.emplace_back(id, value.substr(sep + 1));
        } else if (key == "--ns") {
            opts.ns = value;
        } else if (key == "--log-dir") {
            opts.log_dir = argv[i];
        } else {
            int* field = nullptr;
            if (key == "--runtime") {
                field = &opts.runtime;
            } else if (key == "--print-interval-ms") {
                field = &opts.print_interval_ms;
            } else if (key == "--view-refresh-interval") {
                field = &opts.config.view_refresh_interval;
            } else if (key == "--view-fetch-timeout") {
                field = &opts.config.view_fetch_timeout;
            } else {
                return false;
            }
            const auto end = value.data() + value.size();
            const auto [ptr, ec] = std::from_chars(value.data(), end, *field);
            if (ec != std::errc{} || ptr != end || *field < 0) { return false; }
        }
    }
    return opts.print_interval_ms > 0 && !opts.config.dpu_seed_addrs.empty() &&
           !opts.config.expected_fsid.empty();
}

struct Node {
    bool up;
    bool in;
    std::vector<std::string> addrs;
    bool operator==(const Node&) const = default;
};
using View = std::map<int32_t, Node>;

void print_ids(const char* label, const std::vector<int32_t>& ids)
{
    std::cout << ' ' << label << "=[";
    const char* sep = "";
    for (const auto id : ids) {
        std::cout << sep << id;
        sep = ",";
    }
    std::cout << ']';
}

void print_view(std::string_view ns, uint64_t epoch, const View& view, const View& previous,
                bool initial)
{
    std::cout << "[view] ";
    if (ns.empty()) {
        std::cout << "scope=all";
    } else {
        std::cout << "ns=" << ns << " filter=up+in";
    }
    std::cout << " epoch=" << epoch << " nodes=" << view.size();
    if (!initial && view == previous) {
        std::cout << " unchanged\n";
        return;
    }
    if (!initial) {
        std::vector<int32_t> added, removed, changed, status;
        for (const auto& [id, node] : view) {
            const auto it = previous.find(id);
            if (it == previous.end()) {
                added.push_back(id);
                continue;
            }
            const auto& old = it->second;
            if (old.addrs != node.addrs) { changed.push_back(id); }
            if (old.up != node.up || old.in != node.in) { status.push_back(id); }
        }
        for (const auto& [id, addrs] : previous) {
            if (!view.contains(id)) { removed.push_back(id); }
        }
        print_ids("added", added);
        print_ids("removed", removed);
        print_ids("status_changed", status);
        print_ids("addresses_changed", changed);
    }
    std::cout << '\n';
    if (view.empty()) { return; }
    std::cout << "  OSD  UP  IN  BUSINESS_IPS\n";
    for (const auto& [id, node] : view) {
        const auto& addrs = node.addrs;
        std::cout << "  " << id << "    " << (node.up ? 'Y' : 'N') << "   "
                  << (node.in ? 'Y' : 'N') << "   ";
        const char* sep = "";
        for (const auto& addr : addrs) {
            std::cout << sep << addr;
            sep = ", ";
        }
        if (addrs.empty()) { std::cout << '-'; }
        std::cout << '\n';
    }
}
}  // namespace

int main(int argc, char** argv)
{
    Options opts;
    opts.config.view_refresh_interval = 1;
    const bool help = argc == 2 && std::string_view(argv[1]) == "--help";
    if (help || !parse_options(argc, argv, opts)) {
        std::cerr << "Usage: kv-view-smoke --dpu-seeds <business-addresses> --expected-fsid <uuid> "
                     "[--ns <name; up+in only>] [--runtime <seconds; 0=continuous>] "
                     "[--expect-ip <osd_id=ip; repeatable, checked at exit>] [--require-change] "
                     "[--print-interval-ms <positive milliseconds; default 250>] "
                     "[--view-refresh-interval <seconds; default 1>] [--view-fetch-timeout <seconds>] "
                     "[--log-dir <directory>]\n";
        return help ? EXIT_SUCCESS : EXIT_FAILURE;
    }
    std::signal(SIGINT, stop);
    std::signal(SIGTERM, stop);
    const auto& config = opts.config;
    std::cout << "[start] seeds=" << config.dpu_seed_addrs << " fsid=" << config.expected_fsid
              << " ns=" << (opts.ns.empty() ? "(all)" : opts.ns) << " runtime=";
    if (opts.runtime == 0) {
        std::cout << "continuous";
    } else {
        std::cout << opts.runtime << 's';
    }
    std::cout << " refresh="
              << (config.view_refresh_interval ? config.view_refresh_interval
                                               : KV_VIEW_REFRESH_INTERVAL_DEFAULT)
              << "s fetch_timeout="
              << (config.view_fetch_timeout ? config.view_fetch_timeout
                                            : KV_VIEW_FETCH_TIMEOUT_DEFAULT)
              << "s print_interval=" << opts.print_interval_ms << "ms" << std::endl;

    agent::KVClientAgent client;
    if (const int rc = client.init(config, opts.log_dir); rc != 0) {
        std::cerr << "[error] agent init failed rc=" << rc << '\n';
        return EXIT_FAILURE;
    }
    if (const int rc = client.start(); rc != 0) {
        std::cerr << "[error] agent start failed rc=" << rc << '\n';
        return EXIT_FAILURE;
    }
    std::cout << "[agent] started; observing initial OSDMap and background refresh" << std::endl;

    using namespace std::chrono;
    const auto started = steady_clock::now();
    const auto deadline = started + seconds(opts.runtime);
    auto next_status = started + seconds(10);
    const std::string ns(opts.ns);
    uint64_t last_epoch = 0;
    uint64_t epoch_advances = 0;
    uint64_t view_changes = 0;
    View previous;
    while (!stop_requested) {
        const auto epoch = client.get_epoch();
        if (epoch < last_epoch) {
            std::cerr << "[error] epoch regressed " << last_epoch << " -> " << epoch << '\n';
            return EXIT_FAILURE;
        }
        if (epoch != last_epoch) {
            View view;
            auto nodes = ns.empty() ? client.get_view() : client.get_up_in_by_ns(ns);
            for (auto& node : nodes) {
                view.emplace(node.osd_id, Node{node.up, node.in, std::move(node.addrs)});
            }
            // Skip samples that straddle a refresh of the Agent's cached map.
            if (client.get_epoch() == epoch) {
                if (last_epoch == 0) {
                    const auto elapsed = duration_cast<milliseconds>(steady_clock::now() - started);
                    std::cout << "[ready] initial OSDMap received epoch=" << epoch
                              << " elapsed_ms=" << elapsed.count() << '\n';
                } else {
                    ++epoch_advances;
                    if (view != previous) { ++view_changes; }
                }
                print_view(ns, epoch, view, previous, last_epoch == 0);
                std::cout << std::flush;
                previous = std::move(view);
                last_epoch = epoch;
            }
        }
        if (steady_clock::now() >= next_status) {
            std::cout << (last_epoch ? "[cached] epoch=" : "[waiting] initial OSDMap epoch=")
                      << last_epoch << " nodes=" << previous.size() << std::endl;
            next_status = steady_clock::now() + seconds(10);
        }
        auto next = steady_clock::now() + milliseconds(opts.print_interval_ms);
        if (opts.runtime > 0) {
            if (steady_clock::now() >= deadline) { break; }
            next = std::min(next, deadline);
        }
        // Keep signal handling responsive even with a long print interval.
        while (!stop_requested) {
            const auto now = steady_clock::now();
            if (now >= next) { break; }
            std::this_thread::sleep_until(std::min(next, now + milliseconds(250)));
        }
    }
    std::cout << "[exit] reason=" << (stop_requested ? "signal" : "runtime_elapsed")
              << " initial_map=" << (last_epoch ? "yes" : "no") << " last_epoch=" << last_epoch
              << " epoch_advances=" << epoch_advances << " view_changes=" << view_changes << std::endl;
    if (last_epoch == 0) {
        std::cerr << "[error] no initial OSDMap observed\n";
        return EXIT_FAILURE;
    }
    bool passed = true;
    for (const auto& [id, ip] : opts.expected_ips) {
        const auto it = previous.find(id);
        if (it == previous.end() || std::find(it->second.addrs.begin(), it->second.addrs.end(), ip) ==
                                        it->second.addrs.end()) {
            std::cerr << "[error] final view missing osd." << id << " ip=" << ip << '\n';
            passed = false;
        }
    }
    if (opts.require_change && view_changes == 0) {
        std::cerr << "[error] no membership, status or address change observed\n";
        passed = false;
    }
    return passed ? EXIT_SUCCESS : EXIT_FAILURE;
}
