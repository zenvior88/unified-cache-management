// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

// RC transport adapted from kvclient/impl tests/rxe_appliance.cc.
// Each session owns its QP and staging MR. Storage survives reconnects.
#include <algorithm>
#include <arpa/inet.h>
#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <endian.h>
#include <infiniband/verbs.h>
#include <iostream>
#include <memory>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>
#include "detail/MemoryIoBackend.h"
#include "detail/Process.h"
#include "detail/WorkerControl.h"
#include "kv_types.h"
#include "provider/cpu_roce/roce_tcp_channel.h"
#include "provider/cpu_roce/roce_wire.h"

namespace {
using namespace kvclient::roce;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
namespace io = sim::io;
namespace detail = sim::detail;
using io::Opcode;
static_assert(kv::kCacheKeySizeBytes == io::kKeyBytes);
constexpr unsigned kDepth = 32;
constexpr unsigned kBatch = 16;
constexpr unsigned kSlotBytes = 64 + kBatch * 36;
constexpr unsigned kValueBytes = 1U << 20;
constexpr unsigned kTimeoutMs = 10000;

void Check(bool condition, const char* message)
{
    if (!condition) { throw std::runtime_error(message); }
}

void Check(const kv::Status& status)
{
    if (!status.ok()) { throw std::runtime_error(status.message); }
}

void CheckRc(int rc, const char* operation)
{
    if (rc) {
        throw std::runtime_error(std::string(operation) +
                                 " failed: " + std::strerror(rc > 0 ? rc : errno));
    }
}

unsigned Parse(const char* text, unsigned max)
{
    const auto* end = text + std::strlen(text);
    unsigned value{};
    const auto parsed = std::from_chars(text, end, value);
    Check(parsed.ec == std::errc{} && parsed.ptr == end && value <= max,
          "invalid numeric argument");
    return value;
}

Message Receive(const TcpChannel& socket, std::uint8_t command, const std::uint8_t* first = nullptr)
{
    std::string error;
    std::array<std::uint8_t, kWireMaxFrameBytes> frame{};
    if (first) { frame[0] = *first; }
    const std::size_t skip = first ? 1 : 0;
    Check(socket.RecvAll(frame.data() + skip, kWireHeaderBytes - skip, kTimeoutMs, error));
    std::uint32_t length{};
    Check(PeekBodyLength(frame.data(), kWireHeaderBytes, length) && length <= kWireBodyBytes,
          "invalid handshake length");
    if (length) {
        Check(socket.RecvAll(frame.data() + kWireHeaderBytes, length, kTimeoutMs, error));
    }
    Message message;
    Check(DecodeMessage(frame.data(), kWireHeaderBytes + length, message, error));
    Check(message.cmd == command, "unexpected handshake command");
    return message;
}

struct Buffers {
    std::byte receives[kDepth][kSlotBytes];
    std::byte transfer[kBatch][kValueBytes];
    std::byte reply[16 + kBatch / 2];
};

struct Stats {
    unsigned reads{}, writes{}, replies{};
    std::uint64_t writeBudget = 64 * kValueBytes;
};

class Session {
public:
    Session(Stats& stats, io::MemoryIoBackend& backend, io::Handle handle)
        : stats_(stats), backend_(backend), handle_(handle)
    {
    }

    void Open(const char* address, const char* device, int index = -1)
    {
        in_addr ip{};
        Check(inet_pton(AF_INET, address, &ip) == 1 && ip.s_addr != INADDR_ANY,
              "specify a local IPv4 address");
        std::unique_ptr<ibv_device*, decltype(&ibv_free_device_list)> devices(
            ibv_get_device_list(nullptr), ibv_free_device_list);
        Check(bool(devices), "ibv_get_device_list failed");
        for (auto** d = devices.get(); *d; ++d) {
            if (!std::strcmp(ibv_get_device_name(*d), device)) {
                ctx_.reset(ibv_open_device(*d));
                break;
            }
        }
        Check(bool(ctx_), "cannot open RDMA device");
        ibv_port_attr port{};
        CheckRc(ibv_query_port(ctx_.get(), 1, &port), "ibv_query_port");
        Check(port.state == IBV_PORT_ACTIVE && port.link_layer == IBV_LINK_LAYER_ETHERNET &&
                  port.gid_tbl_len > index,
              "invalid RoCE port or GID index");
        ibv_gid gid{};

        std::array<std::uint8_t, 16> expected{};
        expected[10] = expected[11] = 0xff;
        std::memcpy(expected.data() + 12, &ip, 4);
        // A managed node selects its GID from the exact address registered with MON.
        if (index < 0) {
            for (int i = 0; i < port.gid_tbl_len && i <= 255; ++i) {
                if (!ibv_query_gid(ctx_.get(), 1, i, &gid) &&
                    !std::memcmp(gid.raw, expected.data(), 16)) {
                    index = i;
                    break;
                }
            }
        }
        Check(index >= 0, "no GID matches node IPv4");
        CheckRc(ibv_query_gid(ctx_.get(), 1, index, &gid), "ibv_query_gid");
        Check(std::memcmp(gid.raw, expected.data(), 16) == 0, "source IPv4 and GID differ");
        std::memcpy(local_.gid, gid.raw, 16);
        index_ = index;
        local_.lid = port.lid;
        local_.mtu = port.active_mtu;
        local_.totalQpNum = 1;
        local_.startPsn = 0x385ea;
        local_.qpRdAtom = 1;

        pd_.reset(ibv_alloc_pd(ctx_.get()));
        Check(bool(pd_), "ibv_alloc_pd failed");
        mr_.reset(ibv_reg_mr(pd_.get(), buffers_.get(), sizeof(Buffers), IBV_ACCESS_LOCAL_WRITE));
        Check(bool(mr_), "ibv_reg_mr failed, check memlock");
        receive_.reset(ibv_create_cq(ctx_.get(), kDepth, nullptr, nullptr, 0));
        send_.reset(ibv_create_cq(ctx_.get(), 2, nullptr, nullptr, 0));
        Check(receive_ && send_, "ibv_create_cq failed");
        ibv_qp_init_attr init{};
        init.qp_type = IBV_QPT_RC;
        init.send_cq = send_.get();
        init.recv_cq = receive_.get();
        init.cap.max_send_wr = 2;
        init.cap.max_recv_wr = kDepth;
        init.cap.max_send_sge = init.cap.max_recv_sge = 1;
        qp_.reset(ibv_create_qp(pd_.get(), &init));
        Check(bool(qp_), "ibv_create_qp failed");
        local_.qpn[0] = qp_->qp_num;
        ibv_qp_attr attr{};
        attr.qp_state = IBV_QPS_INIT;
        attr.port_num = 1;
        CheckRc(ibv_modify_qp(qp_.get(), &attr,
                              IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS),
                "ibv_modify_qp INIT");
        for (unsigned i = 0; i < kDepth; ++i) { PostReceive(i); }
    }

    template <class Service>
    bool Run(TcpChannel& listener, bool dropStoreReply, Service service)
    {
        std::string error;
        TcpChannel socket;
        for (;;) {
            if (!service()) return false;
            const auto status = TcpChannel::Accept(listener, 50, socket, error);
            if (status.code != kv::StatusCode::TIMEOUT) {
                Check(status);
                break;
            }
        }
        Handshake(socket);
        auto deadline = Clock::now() + 60s;
        for (;;) {
            if (!service()) return false;
            ibv_wc wc{};
            if (Poll(receive_.get(), IBV_WC_RECV, wc)) {
                Check(wc.wr_id < kDepth && wc.byte_len <= kSlotBytes, "invalid receive completion");
                Execute(buffers_->receives[wc.wr_id], wc.byte_len, dropStoreReply);
                PostReceive(wc.wr_id);
                deadline = Clock::now() + 60s;
                continue;
            }
            Check(Clock::now() < deadline, "idle session timed out");
            // A single-byte read allows a fragmented FIN without losing a partial frame.
            std::uint8_t first{};
            auto status = socket.RecvAll(&first, 1, 1, error);
            if (status.code == kv::StatusCode::TIMEOUT) { continue; }
            if (status.code == kv::StatusCode::CONNECTION_ERROR) { return true; }
            Check(status);
            Receive(socket, kWireCmdDisconnect, &first);
            return true;
        }
    }

private:
    void Handshake(const TcpChannel& socket)
    {
        std::vector<std::uint8_t> frame;
        std::string error;
        const auto hello = Receive(socket, kWireCmdCapability);
        Check(!hello.capabilityReply && hello.requestMajorVersion == kWireCapabilityMajorVersion,
              "invalid capability request");
        Capabilities limits;
        limits.keyLength = kv::kCacheKeySizeBytes;
        limits.ioqDepth = limits.ioqKeyBatch = limits.totalKeyBatch = kDepth;
        limits.storeKeyBatch = limits.retrieveKeyBatch = kBatch;
        limits.deleteKeyBatch = limits.existKeyBatch = kBatch;
        limits.bsrMdts = kValueBytes;
        Check(EncodeCapabilityReply(limits, frame));
        Check(socket.SendAll(frame.data(), frame.size(), kTimeoutMs, error));
        const auto peer = Receive(socket, kWireCmdConnectRequest).qp;
        Check(peer.totalQpNum == 1 && peer.qpn[0] && peer.qpn[0] <= 0xffffff &&
                  peer.startPsn <= 0xffffff && peer.mtu && peer.sl <= 15 && peer.rnrTimer <= 31,
              "bad RC peer parameters");
        ibv_qp_attr rtr{};
        rtr.qp_state = IBV_QPS_RTR;
        rtr.path_mtu = static_cast<ibv_mtu>(std::min(peer.mtu, local_.mtu));
        rtr.dest_qp_num = peer.qpn[0];
        rtr.rq_psn = peer.startPsn;
        rtr.max_dest_rd_atomic = 1;
        rtr.min_rnr_timer = peer.rnrTimer;
        rtr.ah_attr.is_global = 1;
        rtr.ah_attr.dlid = peer.lid ? peer.lid : 0xffff;
        rtr.ah_attr.port_num = 1;
        rtr.ah_attr.sl = peer.sl;
        auto& grh = rtr.ah_attr.grh;
        grh.sgid_index = index_;
        grh.hop_limit = 64;
        grh.traffic_class = peer.trafficClass;
        std::memcpy(grh.dgid.raw, peer.gid, 16);
        CheckRc(ibv_modify_qp(qp_.get(), &rtr,
                              IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN |
                                  IBV_QP_RQ_PSN | IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER),
                "ibv_modify_qp RTR");
        ibv_qp_attr rts{};
        rts.qp_state = IBV_QPS_RTS;
        rts.sq_psn = local_.startPsn;
        rts.timeout = local_.timeout;
        rts.retry_cnt = local_.retryCnt;
        rts.rnr_retry = local_.rnrRetryCnt;
        rts.max_rd_atomic = 1;
        CheckRc(ibv_modify_qp(qp_.get(), &rts,
                              IBV_QP_STATE | IBV_QP_SQ_PSN | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT |
                                  IBV_QP_RNR_RETRY | IBV_QP_MAX_QP_RD_ATOMIC),
                "ibv_modify_qp RTS");
        Check(EncodeConnectRequest(kWireCmdConnectResponse, local_, frame));
        Check(socket.SendAll(frame.data(), frame.size(), kTimeoutMs, error));
        Receive(socket, kWireCmdConnectDone);
        std::cout << "CONNECTED local_qpn=" << local_.qpn[0] << " peer_qpn=" << peer.qpn[0]
                  << std::endl;
    }

    void PostReceive(unsigned slot)
    {
        ibv_sge sge{reinterpret_cast<std::uintptr_t>(buffers_->receives[slot]), kSlotBytes,
                    mr_->lkey};
        ibv_recv_wr request{};
        request.wr_id = slot;
        request.sg_list = &sge;
        request.num_sge = 1;
        ibv_recv_wr* bad{};
        CheckRc(ibv_post_recv(qp_.get(), &request, &bad), "ibv_post_recv");
    }

    static bool Poll(ibv_cq* cq, ibv_wc_opcode opcode, ibv_wc& wc)
    {
        const int n = ibv_poll_cq(cq, 1, &wc);
        Check(n >= 0, "ibv_poll_cq failed");
        if (!n) { return false; }
        if (wc.status != IBV_WC_SUCCESS) { throw std::runtime_error(ibv_wc_status_str(wc.status)); }
        Check(wc.opcode == opcode, "unexpected completion opcode");
        return true;
    }

    // One outstanding data operation at a time. All accesses use remote addresses
    // and keys obtained from the SQE and the local registered scratch space.
    void Transfer(ibv_wr_opcode op, std::byte* data, std::uint32_t length, std::uint64_t remote,
                  std::uint32_t rkey)
    {
        Check(remote && length && remote <= UINT64_MAX - (length - 1), "invalid remote range");
        ibv_sge sge{reinterpret_cast<std::uintptr_t>(data), length, mr_->lkey};
        ibv_send_wr wr{};
        wr.sg_list = &sge;
        wr.num_sge = 1;
        wr.opcode = op;
        wr.send_flags = IBV_SEND_SIGNALED;
        wr.wr.rdma.remote_addr = remote;
        wr.wr.rdma.rkey = rkey;
        ibv_send_wr* bad{};
        CheckRc(ibv_post_send(qp_.get(), &wr, &bad), "ibv_post_send");
        const auto deadline = Clock::now() + 5s;
        ibv_wc wc{};
        const bool read = op == IBV_WR_RDMA_READ;
        while (!Poll(send_.get(), read ? IBV_WC_RDMA_READ : IBV_WC_RDMA_WRITE, wc)) {
            Check(Clock::now() < deadline, "RDMA transfer timed out");
            std::this_thread::yield();
        }
        if (read) {
            ++stats_.reads;
        } else {
            ++stats_.writes;
        }
    }

    void Execute(const std::byte* bytes, unsigned length, bool dropStoreReply)
    {
        Check(length >= 64 && length % 4 == 0, "invalid SQE length");
        io::Dwords words(length / 4);
        std::memcpy(words.data(), bytes, length);
        for (auto& word : words) { word = le32toh(word); }
        const auto sqe = io::DecodeSqe(words.data(), words.size());
        const bool store = sqe.opcode == Opcode::kBatchStore;
        const bool load = sqe.opcode == Opcode::kBatchRetrieve;
        const bool probe = sqe.opcode == Opcode::kKeepAlive;
        const bool query = sqe.opcode == Opcode::kExist;
        Check(store || load || probe || query || sqe.opcode == Opcode::kDelete,
              "unexpected opcode");
        const auto stride = store || load ? io::kBatchEntryBytes : io::kKeyEntryBytes;
        Check(sqe.cid && (words[0] & 0xff00) == (probe ? 0x2000U : 0x6000U) &&
                  sqe.batchNumber <= kBatch && length == 64 + sqe.batchNumber * stride &&
                  words[8] == length - 64 && words[9] == (probe ? 0U : 0x01000000U) &&
                  (words[10] >> 16) == unsigned(query),
              "invalid batch descriptor");
        Check(sqe.responseAddress && !(sqe.responseAddress % 4) && sqe.responseMrKey &&
                  sqe.responseAddress <= UINT64_MAX - sizeof(buffers_->reply),
              "invalid reply");
        for (unsigned i = 0; i < sqe.batchNumber; ++i) {
            const auto* key = bytes + 64 + i * stride + (store || load ? 4 : 0);
            Check(std::any_of(key, key + io::kKeyBytes, [](auto x) { return x != std::byte{}; }) &&
                      std::all_of(key + io::kKeyBytes, key + 16,
                                  [](auto x) { return x == std::byte{}; }),
                  "invalid key or padding");
        }

        // Bound the lifetime and memory footprint of this one-shot test peer.
        Check(backend_.Store().Requests().size() < 4096, "request budget exhausted");
        io::RequestBuffers local;
        for (std::size_t i = 0; i < sqe.entries.size(); ++i) {
            const auto& entry = sqe.entries[i];
            Check(bytes[64 + i * stride + 35] == std::byte{0x40} && entry.length <= kValueBytes,
                  "invalid value descriptor");
            auto* data = buffers_->transfer[i];
            if (store) {
                const auto extent = std::uint64_t{entry.offset} + entry.length;
                Check(extent <= stats_.writeBudget, "test write budget exhausted");
                stats_.writeBudget -= extent;
                Transfer(IBV_WR_RDMA_READ, data, entry.length, entry.bufferAddress,
                         entry.bufferMrKey);
            }
            local.entries.push_back({reinterpret_cast<std::uint8_t*>(data), kValueBytes});
        }
        if (dropStoreReply) {
            Check(store, "expected Store before reconnect");
            backend_.SetDropCompletions(true);
        }
        const auto answer = backend_.Execute(handle_, sqe, local);
        if (dropStoreReply) {
            backend_.SetDropCompletions(false);
            Check(!answer && backend_.Store().Requests().back().status == io::kStatusOk,
                  "expected a committed Store with no reply");
            std::cout << "Store executed, response withheld" << std::endl;
        }
        if (!answer) { return; }
        const auto& cqe = *answer;
        // Never write uninitialized or stale staging bytes for a missing key.
        if (load && (cqe.status == io::kStatusOk || cqe.status == io::kStatusCheckResultBuffer)) {
            for (std::size_t i = 0; i < sqe.entries.size(); ++i) {
                if (cqe.status && ((cqe.result.at(i / 8) >> (4 * (i % 8))) & 15)) { continue; }
                const auto& entry = sqe.entries[i];
                Transfer(IBV_WR_RDMA_WRITE, buffers_->transfer[i], entry.length,
                         entry.bufferAddress, entry.bufferMrKey);
            }
        }
        Reply(sqe, cqe, store || load);
    }

    void Reply(const io::Sqe& sqe, const io::Cqe& cqe, bool data)
    {
        // Only transfer the result bytes reserved by the client, not padded dwords.
        auto& reply = buffers_->reply;
        const auto n = data ? (sqe.batchNumber + 1) / 2 : (sqe.batchNumber + 7) / 8;
        const unsigned size = cqe.status == io::kStatusCheckResultBuffer ? n : 0;
        Check(size <= cqe.result.size() * 4 && 16 + size <= sizeof(reply), "invalid result size");
        std::memset(reply, 0, sizeof(reply));
        for (unsigned i = 0; i < 3; ++i) {
            const auto word = htole32(cqe.head[i]);
            std::memcpy(reply + 4 * i, &word, 4);
        }
        for (unsigned i = 0; i < size; ++i) {
            reply[16 + i] = static_cast<std::byte>(cqe.result[i / 4] >> (8 * (i % 4)));
        }
        Transfer(IBV_WR_RDMA_WRITE, reply, 16 + size, sqe.responseAddress, sqe.responseMrKey);
        // DWORD3 is the publication marker and must be visible last.
        const auto marker = htole32((std::uint32_t{cqe.status} << 17) | cqe.cid);
        std::memcpy(reply + 12, &marker, 4);
        Transfer(IBV_WR_RDMA_WRITE, reply + 12, 4, sqe.responseAddress + 12, sqe.responseMrKey);
        ++stats_.replies;
    }

    Stats& stats_;
    QpInfo local_{};
    unsigned index_{};
    io::MemoryIoBackend& backend_;
    io::Handle handle_;
    // Reverse destruction releases the QP before CQs, MR and backing memory.
    std::unique_ptr<Buffers> buffers_{std::make_unique<Buffers>()};
    std::unique_ptr<ibv_context, decltype(&ibv_close_device)> ctx_{nullptr, ibv_close_device};
    std::unique_ptr<ibv_pd, decltype(&ibv_dealloc_pd)> pd_{nullptr, ibv_dealloc_pd};
    std::unique_ptr<ibv_mr, decltype(&ibv_dereg_mr)> mr_{nullptr, ibv_dereg_mr};
    std::unique_ptr<ibv_cq, decltype(&ibv_destroy_cq)> receive_{nullptr, ibv_destroy_cq};
    std::unique_ptr<ibv_cq, decltype(&ibv_destroy_cq)> send_{nullptr, ibv_destroy_cq};
    std::unique_ptr<ibv_qp, decltype(&ibv_destroy_qp)> qp_{nullptr, ibv_destroy_qp};
};

// Serialize control operations with IO so snapshots see complete commands.
bool ServiceControl(int fd, detail::WorkerControl& control)
{
    pollfd channel{fd, POLLIN, 0};
    const auto ready = ::poll(&channel, 1, 0);
    if (ready == 0 || (ready < 0 && errno == EINTR)) return true;
    Check(ready > 0, "poll control channel failed");
    const auto request = detail::receivePacket(fd, -1);
    if (request.is_null()) return false;
    try {
        detail::sendPacket(fd, {
                                   {"result", control.Apply(request)}
        });
    } catch (const std::exception& error) {
        detail::sendPacket(fd, {
                                   {"error", error.what()}
        });
    }
    return true;
}

void RunManaged(int fd)
{
    const auto init = detail::receivePacket(fd, -1);
    const auto id = init.at("id").get<std::uint32_t>();
    const auto device = init.at("device").get<std::string>();
    const auto endpoint = detail::EndpointOf(init.at("address").get<std::string>());
    io::MemoryIoBackend backend(
        {
            {io::EndpointKey(endpoint), id}
    },
        std::make_unique<io::MemoryIoStore>(kValueBytes));
    const auto handle = backend.Connect(endpoint);
    detail::WorkerControl control(id, endpoint, backend);
    TcpChannel listener;
    std::string error;
    Check(TcpChannel::Listen(endpoint.ip, endpoint.port, 1, listener, error));
    bool ready = false;
    for (;;) {
        Stats stats;
        Session peer(stats, backend, handle);
        peer.Open(endpoint.ip.c_str(), device.c_str());
        if (!ready) {
            detail::sendPacket(fd, {
                                       {"result", true}
            });
            ready = true;
        }
        if (!peer.Run(listener, false, [&] { return ServiceControl(fd, control); })) break;
    }
    backend.Disconnect({handle});
}

}  // namespace

int main(int argc, char** argv)
{
    Stats stats;
    int rc = 0;
    try {
        if (argc == 2) {
            RunManaged(Parse(argv[1], INT32_MAX));
            return 0;
        }
        const bool recover = argc == 6 && std::string_view(argv[5]) == "--recover";
        Check(argc == 5 || recover, "usage: kv-roce-worker <ip> <port> <device> <gid> [--recover]");
        const auto port = Parse(argv[2], 65535);
        Check(port, "port zero is invalid");
        const io::Endpoint endpoint{argv[1], static_cast<std::uint16_t>(port)};
        io::MemoryIoBackend backend(
            {
                {io::EndpointKey(endpoint), 1}
        },
            std::make_unique<io::MemoryIoStore>(kValueBytes));
        const auto handle = backend.Connect(endpoint);
        TcpChannel listener;
        std::string error;
        Check(TcpChannel::Listen(argv[1], port, 1, listener, error));
        for (unsigned session = 0; session < (recover ? 2U : 1U); ++session) {
            Session peer(stats, backend, handle);
            peer.Open(argv[1], argv[3], Parse(argv[4], 255));
            if (!session) { std::cout << "READY " << argv[1] << ' ' << port << std::endl; }
            const auto deadline = Clock::now() + 75s;
            peer.Run(listener, recover && !session, [&] {
                Check(Clock::now() < deadline, "standalone session timeout");
                return true;
            });
        }
        backend.Disconnect({handle});
        std::cout << "MemoryIoBackend commands=" << backend.Store().Requests().size()
                  << " remaining=" << backend.Store().CountForNode(1) << std::endl;
    } catch (const std::exception& e) {
        if (argc == 2) {
            try {
                detail::sendPacket(std::atoi(argv[1]), {
                                                           {"error", e.what()}
                });
            } catch (...) {
            }
        }
        std::cerr << "appliance error: " << e.what() << std::endl;
        rc = 1;
    }
    std::cout << "replies=" << stats.replies << " rdma_reads=" << stats.reads
              << " rdma_writes=" << stats.writes << std::endl;
    return rc;
}
