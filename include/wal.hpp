#pragma once
#include "raft_types.hpp"
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

// On-disk Raft log.
//
// Holds every entry this node has accepted, committed or not: Raft requires an
// entry to be durable before it is acknowledged. Commit markers record how far
// the log was known to be committed, so a restarted node can rebuild its store
// without waiting for a leader. Markers are only a hint and are not fsynced.
//
// All methods throw on I/O failure. After a throw the file state is unknown and
// the WAL must not be used again.
class WAL
{
public:
    // Opens the log and recovers its contents. A record torn by a crash is cut
    // off the end; damage anywhere else throws rather than dropping the
    // acknowledged entries behind it. Files in the old committed-only format
    // are upgraded, keeping the original as <path>.v1.bak.
    explicit WAL(std::string path);
    ~WAL();
    WAL(const WAL &) = delete;
    WAL &operator=(const WAL &) = delete;

    // Entries found at startup. Moves them out; call once.
    std::vector<LogEntry> take_recovered() { return std::move(recovered); }

    // Highest index recorded as committed.
    uint64_t committed() const { return commit_mark; }

    // Append entries and fsync once for the whole batch.
    void append(const std::vector<LogEntry> &entries);

    // Durably remove the entry at `index` and everything after it.
    void truncate_from(uint64_t index);

    void mark_committed(uint64_t index);

private:
    std::string           path;
    int                   fd = -1;
    std::vector<uint64_t> offsets;  // offsets[i] = file offset of entry i + 1
    uint64_t              end = 0;  // file size
    uint64_t              commit_mark = 0;
    std::vector<LogEntry> recovered;

    void recover();
    void upgrade_v1(const std::string &data);
};
