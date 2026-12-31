#pragma once
#include <string>
#include <optional>

enum class Operation
{
    GET,
    PUT,
    DELETE,
    NOOP = 4  // internal: written by a new leader (3 is the wire code for linearizable GET)
};

struct Request
{
    Operation operation;
    std::string key;
    std::optional<std::string> value;
};