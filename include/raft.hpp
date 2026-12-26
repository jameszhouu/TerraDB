#pragma once
#include "engine.hpp"
#include "raft_types.hpp"
#include "response.hpp"
#include <atomic>
#include <chrono>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

class RaftNode
{
public:
    RaftNode(NodeConfig self, std::vector<NodeConfig> peers, Engine &engine);
    ~RaftNode();

    void start();
    void stop();

    // Client-facing entry point. Routes GET locally; PUT/DELETE through Raft.
    Response submit(const Request &req);

    // Current known leader id (-1 if unknown).
    int32_t current_leader() const;

private:
    // ---- Configuration ----
    NodeConfig              self;
    std::vector<NodeConfig> peers;
    Engine                 &engine;

    // ---- Raft persistent state (protected by mu) ----
    uint64_t current_term = 0;
    int32_t  voted_for    = -1;

    // ---- Raft volatile state ----
    mutable std::mutex mu;
    RaftRole   role      = RaftRole::Follower;
    int32_t    leader_id = -1;

    std::vector<LogEntry> log;      // in-memory log (committed + uncommitted)
    uint64_t commit_index  = 0;
    uint64_t last_applied  = 0;

    // ---- Leader state (valid only when role == Leader) ----
    std::vector<uint64_t> next_index;
    std::vector<uint64_t> match_index;

    // ---- Election ----
    std::chrono::steady_clock::time_point last_heartbeat;
    int election_timeout_ms = 300;

    // ---- Commit waiters (leader) ----
    std::map<uint64_t, std::shared_ptr<std::promise<bool>>> commit_waiters;

    // ---- Lifecycle ----
    std::atomic<bool> stopped{false};
    std::thread       election_thread;
    std::thread       heartbeat_thread;
    std::thread       peer_listener_thread;

    // ---- Background loops ----
    void election_timer_loop();
    void heartbeat_loop();
    void peer_listener_loop();
    void handle_peer_connection(int fd);

    // ---- RPC handlers (acquire mu internally) ----
    AppendEntriesRsp handle_append_entries(const AppendEntriesReq &req,
                                           const std::vector<LogEntry> &entries);
    RequestVoteRsp   handle_request_vote(const RequestVoteReq &req);

    // ---- Leader actions ----
    void start_election();
    void become_leader_locked();                    // called with mu held
    void send_append_entries_to_all();
    void send_append_entries_to_peer(size_t idx);
    void try_advance_commit_locked();               // called with mu held
    void apply_up_to_locked(uint64_t new_commit);  // called with mu held

    // ---- Persistent state ----
    void save_persistent_state();   // called with mu held
    void load_persistent_state();   // called before threads start

    // ---- Helpers ----
    uint64_t last_log_index() const { return log.empty() ? 0 : log.back().index; }
    uint64_t last_log_term()  const { return log.empty() ? 0 : log.back().term; }
    uint64_t term_at(uint64_t idx) const
    {
        return (idx == 0 || idx > log.size()) ? 0 : log[idx - 1].term;
    }
    Response not_leader_response() const;
};
