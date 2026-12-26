// Simple CLI client for terradb.
// Usage:
//   ./cli <port> get <key>
//   ./cli <port> put <key> <value>
//   ./cli <port> del <key>
#include "net_utils.hpp"
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <unistd.h>

int main(int argc, char *argv[])
{
    if (argc < 4)
    {
        fprintf(stderr, "Usage: %s <port> <get|put|del> <key> [value]\n", argv[0]);
        return 1;
    }

    uint16_t port = static_cast<uint16_t>(atoi(argv[1]));
    const char *cmd = argv[2];
    const char *key = argv[3];
    const char *val = (argc > 4) ? argv[4] : "";

    uint32_t op;
    if      (strcmp(cmd, "get") == 0) op = 0;
    else if (strcmp(cmd, "put") == 0) op = 1;
    else if (strcmp(cmd, "del") == 0) op = 2;
    else { fprintf(stderr, "Unknown command: %s\n", cmd); return 1; }

    int fd = connect_to_peer("127.0.0.1", port);
    if (fd < 0) { perror("connect"); return 1; }

    uint32_t key_len = static_cast<uint32_t>(strlen(key));
    uint32_t val_len = (op == 1) ? static_cast<uint32_t>(strlen(val)) : 0;

    struct { uint32_t op, key_len, val_len; } req_hdr{op, key_len, val_len};
    net_write(fd, &req_hdr, sizeof(req_hdr));
    if (key_len) net_write(fd, key, key_len);
    if (val_len) net_write(fd, val, val_len);

    struct { uint32_t status; int32_t leader_hint; uint32_t data_len; } rsp_hdr{};
    if (!net_read(fd, &rsp_hdr, sizeof(rsp_hdr))) { fprintf(stderr, "no response\n"); return 1; }

    std::string data(rsp_hdr.data_len, '\0');
    if (rsp_hdr.data_len) net_read(fd, data.data(), rsp_hdr.data_len);
    ::close(fd);

    switch (rsp_hdr.status)
    {
    case 0:
        if (!data.empty()) printf("%s\n", data.c_str());
        else               printf("ok\n");
        break;
    case 1:
        fprintf(stderr, "error: %s\n", data.c_str());
        return 1;
    case 2:
        fprintf(stderr, "not leader (leader=%d)\n", rsp_hdr.leader_hint);
        return 2;
    }
    return 0;
}
