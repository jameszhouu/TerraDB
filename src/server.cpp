#include "server.hpp"
#include "net_utils.hpp"
#include <arpa/inet.h>
#include <cstdio>
#include <cstring>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

ClientServer::ClientServer(uint16_t port, RaftNode &raft)
    : port(port), raft(raft) {}

ClientServer::~ClientServer() { stop(); }

void ClientServer::start()
{
    server_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    int opt = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port        = htons(port);
    bind(server_fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr));
    listen(server_fd, 32);

    printf("[client server] listening on port %u\n", port);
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
    {
        int fd = ::accept(server_fd, nullptr, nullptr);
        if (fd < 0) continue;
        std::thread([this, fd] { handle_client(fd); ::close(fd); }).detach();
    }
}

void ClientServer::handle_client(int fd)
{
    while (true)
    {
        // Read request header: op key_len val_len (each uint32_t).
        struct { uint32_t op, key_len, val_len; } hdr{};
        if (!net_read(fd, &hdr, sizeof(hdr))) return;

        std::string key(hdr.key_len, '\0');
        std::string val(hdr.val_len, '\0');
        if (hdr.key_len && !net_read(fd, key.data(), hdr.key_len)) return;
        if (hdr.val_len && !net_read(fd, val.data(), hdr.val_len)) return;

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
