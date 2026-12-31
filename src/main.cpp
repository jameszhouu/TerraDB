#include "net_utils.hpp"
#include "raft.hpp"
#include "server.hpp"
#include <cstdio>
#include <cstdlib>
#include <csignal>
#include <exception>
#include <string>
#include <sys/stat.h>
#include <unistd.h>

static int run(int argc, char *argv[])
{
    setbuf(stdout, nullptr);  // immediate output even when redirected to file

    if (argc < 3)
    {
        fprintf(stderr, "Usage: %s <node_id> <total_nodes>\n", argv[0]);
        fprintf(stderr, "  node_id:     0-based index of this node\n");
        fprintf(stderr, "  total_nodes: total cluster size (1, 3, or 5)\n");
        return 1;
    }

    uint32_t my_id      = static_cast<uint32_t>(atoi(argv[1]));
    int      total      = atoi(argv[2]);

    if (total < 1 || my_id >= static_cast<uint32_t>(total))
    {
        fprintf(stderr, "node_id must be in [0, total_nodes)\n");
        return 1;
    }

    // A connection closed by the other side must fail that write, not kill us.
    signal(SIGPIPE, SIG_IGN);

    // Ensure data directory exists.
    mkdir("data", 0755);

    // Build cluster config.  All nodes run on localhost.
    // client_port = 8080 + id,  peer_port = 9080 + id
    std::vector<NodeConfig> all_nodes;
    for (int i = 0; i < total; i++)
        all_nodes.push_back({(uint32_t)i, "127.0.0.1",
                              (uint16_t)(9080 + i), (uint16_t)(8080 + i)});

    NodeConfig self = all_nodes[my_id];
    std::vector<NodeConfig> peers;
    for (auto &n : all_nodes)
        if (n.id != my_id) peers.push_back(n);

    // Claim both ports before touching the WAL. If this node is already running,
    // recovery could otherwise cut off a record it is in the middle of writing.
    int client_fd = listen_on(self.client_port);
    int peer_fd   = listen_on(self.peer_port);

    // WAL is per-node.
    char wal_path[256];
    snprintf(wal_path, sizeof(wal_path), "data/node_%u.wal", my_id);

    WAL        wal(wal_path);
    Engine     engine;
    RaftNode   raft(self, peers, engine, wal);
    ClientServer server(raft);

    raft.start(peer_fd);
    server.start(client_fd);

    printf("[node %u] running.  client_port=%u  peer_port=%u  cluster_size=%d\n",
           my_id, self.client_port, self.peer_port, total);

    // Block until killed.
    sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGINT);
    sigaddset(&set, SIGTERM);
    sigprocmask(SIG_BLOCK, &set, nullptr);
    int sig = 0;
    sigwait(&set, &sig);

    printf("\n[node %u] shutting down\n", my_id);
    // Everything acknowledged is already on disk, so exit without destroying
    // objects that detached connection threads may still be using.
    _exit(0);
}


int main(int argc, char *argv[])
{
    try
    {
        return run(argc, argv);
    }
    catch (const std::exception &e)
    {
        fprintf(stderr, "fatal: %s\n", e.what());
        return 1;
    }
}
