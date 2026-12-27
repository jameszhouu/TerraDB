// Smart client for terradb.
// Writes are automatically forwarded to the leader.
// Reads default to linearizable (read index); --stale for fast local reads.
//
// Usage:
//   ./client <port> get <key> [--stale]
//   ./client <port> put <key> <value>
//   ./client <port> del <key>
#include "net_utils.hpp"
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <unistd.h>

struct RspResult
{
    uint32_t status;
    int32_t  leader_hint;
    std::string data;
};

static RspResult do_request(uint16_t port, uint32_t op,
                             const char *key, const char *val)
{
    int fd = connect_to_peer("127.0.0.1", port);
    if (fd < 0) return {99, -1, "connection refused"};

    uint32_t key_len = static_cast<uint32_t>(strlen(key));
    uint32_t val_len = (op == 1) ? static_cast<uint32_t>(strlen(val)) : 0;

    struct { uint32_t op, key_len, val_len; } req_hdr{op, key_len, val_len};
    bool ok = net_write(fd, &req_hdr, sizeof(req_hdr));
    if (ok && key_len) ok = net_write(fd, key, key_len);
    if (ok && val_len) ok = net_write(fd, val, val_len);
    if (!ok) { ::close(fd); return {99, -1, "send failed"}; }

    struct { uint32_t status; int32_t leader_hint; uint32_t data_len; } rsp_hdr{};
    if (!net_read(fd, &rsp_hdr, sizeof(rsp_hdr))) { ::close(fd); return {99, -1, "no response"}; }

    std::string data(rsp_hdr.data_len, '\0');
    if (rsp_hdr.data_len) net_read(fd, data.data(), rsp_hdr.data_len);
    ::close(fd);

    return {rsp_hdr.status, rsp_hdr.leader_hint, std::move(data)};
}

int main(int argc, char *argv[])
{
    if (argc < 4)
    {
        fprintf(stderr, "Usage: %s <port> <get|put|del> <key> [value] [--stale]\n", argv[0]);
        return 1;
    }

    uint16_t port    = static_cast<uint16_t>(atoi(argv[1]));
    const char *cmd  = argv[2];
    const char *key  = argv[3];
    const char *val  = "";
    bool stale       = false;

    if (strcmp(cmd, "put") == 0)
    {
        if (argc < 5) { fprintf(stderr, "put requires a value\n"); return 1; }
        val = argv[4];
    }

    for (int i = 4; i < argc; i++)
        if (strcmp(argv[i], "--stale") == 0) stale = true;

    uint32_t op;
    if      (strcmp(cmd, "get") == 0) op = stale ? 0 : 3;  // 3 = linearizable GET
    else if (strcmp(cmd, "put") == 0) op = 1;
    else if (strcmp(cmd, "del") == 0) op = 2;
    else { fprintf(stderr, "unknown command: %s\n", cmd); return 1; }

    uint16_t try_port = port;

    // For writes, follow leader redirects (up to 3 hops).
    // For reads, a single attempt is enough (follower contacts leader internally).
    int max_attempts = (op == 1 || op == 2) ? 4 : 1;

    for (int attempt = 0; attempt < max_attempts; attempt++)
    {
        auto r = do_request(try_port, op, key, val);

        if (r.status == 0)
        {
            if (!r.data.empty()) printf("%s\n", r.data.c_str());
            else                 printf("ok\n");
            return 0;
        }
        if (r.status == 1)
        {
            fprintf(stderr, "error: %s\n", r.data.c_str());
            return 1;
        }
        if (r.status == 2 && r.leader_hint >= 0)
        {
            // Not the leader — redirect to the hinted node.
            try_port = static_cast<uint16_t>(8080 + r.leader_hint);
            continue;
        }

        fprintf(stderr, "not leader (leader=%d)\n", r.leader_hint);
        return 2;
    }

    fprintf(stderr, "could not find leader after retries\n");
    return 1;
}
