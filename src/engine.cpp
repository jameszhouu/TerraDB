#include "engine.hpp"

Engine::Engine(const char *wal_path) : wal(wal_path)
{
    committed_log = wal.replay();
    for (const auto &entry : committed_log)
    {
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
}

std::optional<std::string> Engine::get(const std::string &key) const
{
    std::shared_lock lock(store_mu);
    auto it = store.find(key);
    if (it == store.end()) return std::nullopt;
    return it->second;
}

void Engine::apply(const LogEntry &entry)
{
    wal.append_entry(entry);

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

    committed_log.push_back(entry);
}
