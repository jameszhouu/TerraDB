#pragma once
#include "raft.hpp"
#include <atomic>
#include <cstdint>
#include <thread>

// Client-facing TCP server.
// Protocol:
//   Request:  op(4) key_len(4) val_len(4) key val
//   Response: status(4) leader_hint(4) data_len(4) data
//
// status: 0=ok 1=error 2=not_leader
class ClientServer
{
public:
    ClientServer(uint16_t port, RaftNode &raft);
    ~ClientServer();

    void start();
    void stop();

private:
    uint16_t   port;
    RaftNode  &raft;
    int        server_fd = -1;
    std::atomic<bool> stopped{false};
    std::thread listener_thread;

    void listener_loop();
    void handle_client(int fd);
};
