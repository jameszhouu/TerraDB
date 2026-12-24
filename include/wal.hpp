#pragma once
#include "request.hpp"
#include <cerrno>
#include <cstddef>
#include <string>
#include <unistd.h>
#include <vector>

struct WAL_HEADER
{
    Operation operation;
    uint64_t uid;
    uint32_t key_size;
    uint32_t value_size = 0;
};

struct WALEntry
{
    WAL_HEADER header;
    std::string key;
    std::string value;
};

class WAL
{
public:
    int uid = 0;
    WAL(const char *path);
    int append(const Request &request, const WAL_HEADER &header);
    std::vector<WALEntry> replay();

private:
    int fd = -1;
    int write(const void *buf, size_t len);
    int read(void *buf, size_t len);
};