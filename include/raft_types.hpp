#pragma once
#include <cstdint>
#include <optional>
#include <string>
#include "request.hpp"

enum class RaftRole { Follower, Candidate, Leader };

enum class RpcType : uint32_t {
    AppendEntries    = 1,
    AppendEntriesRsp = 2,
    RequestVote      = 3,
    RequestVoteRsp   = 4,
    ReadIndex        = 5,
    ReadIndexRsp     = 6,
};

// Sent by a follower (or directly by a client node) to the leader to obtain the
// current commit_index after the leader has confirmed its own leadership.
struct ReadIndexReq {
    uint64_t term;
};

struct ReadIndexRsp {
    uint64_t term;
    uint64_t read_index;  // leader's commit_index after leadership is confirmed
    uint64_t success;     // 0 = not leader / unavailable, 1 = ok
};

struct LogEntry {
    uint64_t  index = 0;
    uint64_t  term  = 0;
    Operation op    = Operation::GET;
    std::string key;
    std::string value;
};

// All wire-format structs use uint64_t fields to avoid padding surprises.
struct RpcHeader {
    uint32_t type;
    uint32_t length;
};

struct AppendEntriesReq {
    uint64_t term;
    uint64_t leader_id;
    uint64_t prev_log_index;
    uint64_t prev_log_term;
    uint64_t leader_commit;
    uint64_t entry_count;
};

struct AppendEntriesRsp {
    uint64_t term;
    uint64_t match_index;
    uint64_t success;   // 0 or 1
};

struct RequestVoteReq {
    uint64_t term;
    uint64_t candidate_id;
    uint64_t last_log_index;
    uint64_t last_log_term;
};

struct RequestVoteRsp {
    uint64_t term;
    uint64_t vote_granted;  // 0 or 1
};

struct NodeConfig {
    uint32_t    id;
    std::string host;
    uint16_t    peer_port;
    uint16_t    client_port;
};
