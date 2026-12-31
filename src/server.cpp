#include "server.hpp"
#include "net_utils.hpp"
#include <arpa/inet.h>
#include <cstdio>
#include <cstring>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

ClientServer::ClientServer(RaftNode &raft) : raft(raft) {}

ClientServer::~ClientServer() { stop(); }

void ClientServer::start(int listen_fd)
{
    server_fd = listen_fd;
    listener_thread = std::thread([this] { listener_loop(); });
}

void ClientServer::stop()
{
    if (stopped.exchange(true)) return;
    if (server_fd >= 0) { ::close(server_fd); server_fd = -1; }
    if (listener_thread.joinable()) listener_thread.detach();
}

void ClientServer::listener_loop()
{
    while (!stopped)
        accept_and_serve(server_fd, [this](int fd) { handle_client(fd); });
}

void ClientServer::handle_client(int fd)
{
    while (true)
    {
        // Read request header: op key_len val_len (each uint32_t).
        struct { uint32_t op, key_len, val_len; } hdr{};
        if (!net_read(fd, &hdr, sizeof(hdr))) return;

        if (hdr.key_len > MAX_KEY_SIZE || hdr.val_len > MAX_VALUE_SIZE)
        {
            // Skip the payload so the connection stays usable.
            if (!net_discard(fd, uint64_t{hdr.key_len} + hdr.val_len)) return;
            const std::string msg = "key or value too large";
            struct { uint32_t status; int32_t leader_hint; uint32_t data_len; } err{
                1, raft.current_leader(), static_cast<uint32_t>(msg.size())
            };
            if (!net_write(fd, &err, sizeof(err)) ||
                !net_write(fd, msg.data(), msg.size())) return;
            continue;
        }

        std::string key, val;
        if (!net_read_string(fd, key, hdr.key_len)) return;
        if (!net_read_string(fd, val, hdr.val_len)) return;

        // op=3: linearizable GET — served from local state machine only after
        // confirming the leader's commit_index has been applied here.
        uint32_t status;
        int32_t  leader = raft.current_leader();
        std::string data;

        if (hdr.op == 3)
        {
            auto [ok, val_opt] = raft.committed_get(key);
            if (!ok)
            {
                status = 1;
                data   = "read index unavailable: leader unreachable";
            }
            else if (!val_opt)
            {
                status = 1;
                data   = "key not found";
            }
            else
            {
                status = 0;
                data   = *val_opt;
            }
        }
        else
        {
            Request req;
            req.operation = static_cast<Operation>(hdr.op);
            req.key       = std::move(key);
            if (hdr.val_len) req.value = std::move(val);

            Response resp = raft.submit(req);

            status = (resp.status_code == StatusCode::Ok) ? 0 : 1;
            if (status == 1 && resp.status_message.rfind("not leader", 0) == 0)
                status = 2;
            data = resp.response.value_or((status != 0) ? resp.status_message : "");
        }

        struct { uint32_t status; int32_t leader_hint; uint32_t data_len; } rsp_hdr{
            status, leader, static_cast<uint32_t>(data.size())
        };
        if (!net_write(fd, &rsp_hdr, sizeof(rsp_hdr))) return;
        if (!data.empty() && !net_write(fd, data.data(), data.size())) return;
    }
}
