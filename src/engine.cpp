#include "engine.hpp"
#include <mutex>

std::optional<std::string> Engine::get(const std::string &key) const
{
    std::shared_lock lock(store_mu);
    auto it = store.find(key);
    if (it == store.end()) return std::nullopt;
    return it->second;
}

void Engine::apply(const LogEntry &entry)
{
    std::unique_lock lock(store_mu);
    switch (entry.op)
    {
    case Operation::PUT:
        store[entry.key] = entry.value;
        break;
    case Operation::DELETE:
        store.erase(entry.key);
        break;
    default:
        break;
    }
}
