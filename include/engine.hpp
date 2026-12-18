#pragma once
#include <unordered_map>
#include "wal.hpp"
#include "response.hpp"
#include "request.hpp"

class Engine
{
public:
    Engine()
    {
        const char *path = "/Users/jameszhou/terradb/data/logs.wal";
        wal = new WAL(path);
    };
    Response execute(const Request &request);
    Response _get(const Request &request, Response &response);
    Response _put(const Request &request, Response &response);
    Response _delete(const Request &request, Response &response);
    ~Engine()
    {
        delete wal;
    }

private:
    std::unordered_map<std::string, std::string> store;
    WAL *wal;
};