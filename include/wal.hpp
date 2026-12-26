#pragma once
#include "raft_types.hpp"
#include <cerrno>
#include <cstddef>
#include <unistd.h>
#include <vector>

// Internal on-disk record header.
struct WAL_HEADER {
    uint64_t index;
    uint64_t term;
    uint32_t op;
    uint32_t key_size;
    uint32_t value_size;
    uint32_t _pad;  // keep struct 8-byte aligned
};

class WAL
{
public:
    WAL(const char *path);

    // Append a committed log entry. Returns -1 on failure.
    int append_entry(const LogEntry &entry);

    // Read all entries from the beginning of the file.
    std::vector<LogEntry> replay();

private:
    int fd = -1;

    bool write_bytes(const void *buf, size_t len);
    bool read_bytes(void *buf, size_t len);
};
