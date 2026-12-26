#pragma once
#include "raft_types.hpp"
#include "wal.hpp"
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

class Engine
{
public:
    explicit Engine(const char *wal_path);

    // Stale read — safe to call from any thread concurrently.
    std::optional<std::string> get(const std::string &key) const;

    // Apply a committed Raft log entry. Writes to WAL and updates the store.
    // Must not be called concurrently with other apply() calls.
    void apply(const LogEntry &entry);

    // Committed entries rebuilt from WAL at startup. Used by RaftNode to
    // initialize its in-memory log.
    const std::vector<LogEntry> &committed_entries() const { return committed_log; }

private:
    mutable std::shared_mutex store_mu;
    std::unordered_map<std::string, std::string> store;
    std::vector<LogEntry> committed_log;
    WAL wal;
};
