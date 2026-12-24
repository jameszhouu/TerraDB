#pragma once
#include <unordered_map>
#include <optional>
#include "wal.hpp"
#include "response.hpp"
#include "request.hpp"

class Engine
{
public:
    Engine();
    Response execute(const Request &request);
    Response _get(const Request &request, Response &response);
    Response _put(const Request &request, Response &response);
    Response _delete(const Request &request, Response &response);

private:
    std::unordered_map<std::string, std::string> store;
    const char *path = "/Users/jameszhou/terradb/data/logs.wal";
    WAL wal{path};
};