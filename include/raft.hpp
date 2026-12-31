#pragma once
#include "engine.hpp"
#include "raft_types.hpp"
#include "response.hpp"
#include "wal.hpp"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

class RaftNode
{
public:
    RaftNode(NodeConfig self, std::vector<NodeConfig> peers, Engine &engine, WAL &wal);
    ~RaftNode();

    // Serve peers on an already listening socket and start the background loops.
    void start(int peer_listen_fd);
    void stop();

    // Client-facing entry point. Routes GET locally; PUT/DELETE through Raft.
    Response submit(const Request &req);

    // Linearizable read: waits until last_applied >= leader's current commit_index.
    // Returns {true, value} on success, {false, _} if the leader is unreachable.
    std::pair<bool, std::optional<std::string>> committed_get(const std::string &key);

    // Current known leader id (-1 if unknown).
    int32_t current_leader() const;

private:
    // ---- Configuration ----
    NodeConfig              self;
    std::vector<NodeConfig> peers;
    Engine                 &engine;
    WAL                    &wal;   // protected by mu; mirrors `log` on disk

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

    // Each peer has at most one sender thread, so a peer that stops responding
    // cannot make threads pile up. Requests made meanwhile are coalesced.
    struct PeerSender
    {
        bool active = false;
        bool again  = false;  // something new to send once the current RPC ends
        // Start time of the newest RPC in this term that the peer answered.
        std::chrono::steady_clock::time_point last_ack{};
    };
    std::vector<PeerSender> senders;
    std::condition_variable ack_cv;  // signalled when last_ack or role changes

    // ---- Election ----
    std::chrono::steady_clock::time_point last_heartbeat;
    int election_timeout_ms = 300;

    // ---- Commit waiters (leader) ----
    struct CommitWaiter
    {
        uint64_t term;  // the slot may be refilled by another leader's entry
        std::shared_ptr<std::promise<bool>> promise;
    };
    std::map<uint64_t, CommitWaiter> commit_waiters;

    // ---- Lifecycle ----
    std::atomic<bool> stopped{false};
    std::thread       election_thread;
    std::thread       heartbeat_thread;
    std::thread       peer_listener_thread;

    // ---- Background loops ----
    void election_timer_loop();
    void heartbeat_loop();
    void peer_listener_loop(int listen_fd);
    void handle_peer_connection(int fd);

    // ---- RPC handlers (acquire mu internally) ----
    AppendEntriesRsp handle_append_entries(const AppendEntriesReq &req,
                                           const std::vector<LogEntry> &entries);
    RequestVoteRsp   handle_request_vote(const RequestVoteReq &req);
    ReadIndexRsp     handle_read_index(const ReadIndexReq &req);

    // ---- Leader actions ----
    void start_election();
    void become_leader_locked();                    // called with mu held
    // Step down, adopting `term` if it is newer. Pending client writes are
    // failed: whether they survive is now up to the next leader.
    void become_follower_locked(uint64_t term);
    void send_append_entries_to_all();
    void peer_sender_loop(size_t idx);
    // One RPC. Returns true if there is more to send right away.
    bool send_append_entries_to_peer(size_t idx);
    bool known_peer(uint64_t id) const;
    // Hold off an election: a leader of at least our term is talking to us.
    void note_leader_contact(uint64_t term);
    void try_advance_commit_locked();               // called with mu held
    void apply_up_to_locked(uint64_t new_commit);  // called with mu held

    // ---- Log changes: durable on return, called with mu held ----
    void append_to_log_locked(const std::vector<LogEntry> &entries);
    void truncate_log_locked(uint64_t from_index);

    // ---- Persistent state ----
    // ---- Read index helpers ----
    // Returns commit_index once a quorum has answered an RPC sent after this
    // call began, proving we were still leader. 0 on failure.
    uint64_t get_leader_read_index();
    // Contacts the leader for its read_index (follower path).
    uint64_t get_follower_read_index();
    // Spins (5 ms poll) until last_applied >= target or timeout_ms elapses.
    bool     wait_until_applied(uint64_t target, int timeout_ms);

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
