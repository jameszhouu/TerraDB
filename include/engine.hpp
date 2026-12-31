#pragma once
#include "raft_types.hpp"
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>

// In-memory key-value state machine. Durability is the WAL's job; the store is
// rebuilt by re-applying committed entries at startup.
class Engine
{
public:
    // Stale read — safe to call from any thread concurrently.
    std::optional<std::string> get(const std::string &key) const;

    // Apply a committed Raft log entry.
    void apply(const LogEntry &entry);

private:
    mutable std::shared_mutex store_mu;
    std::unordered_map<std::string, std::string> store;
};
