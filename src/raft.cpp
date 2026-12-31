#include "raft.hpp"
#include "file_utils.hpp"
#include "net_utils.hpp"
#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <fcntl.h>
#include <netinet/in.h>
#include <stdexcept>
#include <sys/socket.h>
#include <unistd.h>

// Once a write to disk fails we no longer know what is stored, so the only safe
// move is to stop before acknowledging anything. The node recovers on restart.
template <typename F>
static void persist_or_die(F &&fn)
{
    try
    {
        fn();
    }
    catch (const std::exception &e)
    {
        fprintf(stderr, "fatal: cannot persist Raft state: %s\n", e.what());
        _exit(1);
    }
}

// ============================================================
//  Constructor / Destructor
// ============================================================

RaftNode::RaftNode(NodeConfig self, std::vector<NodeConfig> peers, Engine &engine, WAL &wal)
    : self(std::move(self)), peers(std::move(peers)), engine(engine), wal(wal)
{
    // Seed randomness per node so elections don't all fire simultaneously.
    srand(this->self.id * 1234567u + 42u);

    // Entries past the commit mark stay unapplied until a leader commits them.
    log = wal.take_recovered();
    commit_index = wal.committed();
    while (last_applied < commit_index)
        engine.apply(log[last_applied++]);

    next_index.assign(this->peers.size(), last_log_index() + 1);
    match_index.assign(this->peers.size(), 0);

    last_heartbeat = std::chrono::steady_clock::now();
    election_timeout_ms = 300 + (rand() % 300);

    load_persistent_state();
}

RaftNode::~RaftNode()
{
    stop();
}

// ============================================================
//  Lifecycle
// ============================================================

void RaftNode::start()
{
    election_thread      = std::thread([this] { election_timer_loop(); });
    heartbeat_thread     = std::thread([this] { heartbeat_loop(); });
    peer_listener_thread = std::thread([this] { peer_listener_loop(); });
}

void RaftNode::stop()
{
    if (stopped.exchange(true)) return;
    if (election_thread.joinable())  election_thread.join();
    if (heartbeat_thread.joinable()) heartbeat_thread.join();
    peer_listener_thread.detach();   // blocked on accept(); let it die on exit
}

// ============================================================
//  Client API
// ============================================================

Response RaftNode::submit(const Request &req)
{
    // GETs are served locally (stale but fast).
    if (req.operation == Operation::GET)
    {
        auto val = engine.get(req.key);
        if (!val)
            return {StatusCode::Error, "key not found", {}};
        return {StatusCode::Ok, "ok", val};
    }

    // Best-effort pre-check for DELETE: reject early if key is absent.
    // (The check races with concurrent deletes but that's acceptable.)
    if (req.operation == Operation::DELETE && !engine.get(req.key))
        return {StatusCode::Error, "key does not exist inside database", {}};

    if (req.operation != Operation::PUT && req.operation != Operation::DELETE)
        return {StatusCode::Error, "unknown operation", {}};

    // PUT / DELETE go through Raft consensus.
    auto prom = std::make_shared<std::promise<bool>>();
    auto fut  = prom->get_future();
    bool single_node = false;
    uint64_t index = 0, term = 0;

    {
        std::lock_guard lock(mu);

        if (role != RaftRole::Leader)
            return not_leader_response();

        LogEntry entry;
        entry.index = last_log_index() + 1;
        entry.term  = current_term;
        entry.op    = req.operation;
        entry.key   = req.key;
        entry.value = req.value.value_or("");
        append_to_log_locked({entry});

        index = entry.index;
        term  = entry.term;
        commit_waiters[index] = {term, prom};

        if (peers.empty())
        {
            // Single-node cluster: commit immediately.
            commit_index = entry.index;
            apply_up_to_locked(commit_index);
            single_node = true;
        }
    }

    if (!single_node)
        send_append_entries_to_all();

    if (fut.wait_for(std::chrono::seconds(5)) != std::future_status::ready)
    {
        std::lock_guard lock(mu);
        auto it = commit_waiters.find(index);
        if (it != commit_waiters.end() && it->second.promise == prom)
        {
            commit_waiters.erase(it);
            return {StatusCode::Error, "commit timeout: write may still take effect", {}};
        }
        // Otherwise it was resolved while we were timing out.
    }

    if (!fut.get())
        return {StatusCode::Error, "leadership lost: write may still take effect", {}};

    return {StatusCode::Ok, "ok", {}};
}

int32_t RaftNode::current_leader() const
{
    std::lock_guard lock(mu);
    return leader_id;
}

Response RaftNode::not_leader_response() const
{
    std::string msg = "not leader";
    if (leader_id >= 0)
        msg += " (leader=" + std::to_string(leader_id) + ")";
    return {StatusCode::Error, msg, {}};
}

// ============================================================
//  Election timer
// ============================================================

void RaftNode::election_timer_loop()
{
    while (!stopped)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));

        bool should_elect = false;
        {
            std::lock_guard lock(mu);
            if (role == RaftRole::Leader)
            {
                last_heartbeat = std::chrono::steady_clock::now();
                continue;
            }
            auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - last_heartbeat);
            if (elapsed.count() >= election_timeout_ms)
                should_elect = true;
        }

        if (should_elect)
            start_election();
    }
}

void RaftNode::start_election()
{
    uint64_t term, last_idx, last_t;
    uint32_t my_id;
    std::vector<NodeConfig> peers_snap;

    {
        std::lock_guard lock(mu);
        if (role == RaftRole::Leader) return;

        current_term++;
        role       = RaftRole::Candidate;
        voted_for  = static_cast<int32_t>(self.id);
        leader_id  = -1;
        election_timeout_ms = 300 + (rand() % 300);
        last_heartbeat = std::chrono::steady_clock::now();
        save_persistent_state();

        term      = current_term;
        last_idx  = last_log_index();
        last_t    = last_log_term();
        my_id     = self.id;
        peers_snap = peers;
    }

    printf("[node %u] starting election for term %llu\n", my_id, (unsigned long long)term);

    std::atomic<int> votes{1};  // voted for self
    int quorum = static_cast<int>(peers_snap.size() + 1) / 2 + 1;
    std::vector<std::thread> threads;

    for (const auto &peer : peers_snap)
    {
        threads.emplace_back([&, peer]() {
            int fd = connect_to_peer(peer.host, peer.peer_port);
            if (fd < 0) return;

            RequestVoteReq rv{term, my_id, last_idx, last_t};
            RpcHeader hdr{static_cast<uint32_t>(RpcType::RequestVote), sizeof(rv)};
            if (!net_write(fd, &hdr, sizeof(hdr)) || !net_write(fd, &rv, sizeof(rv)))
            { ::close(fd); return; }

            RpcHeader rsp_hdr{};
            RequestVoteRsp rsp{};
            if (!net_read(fd, &rsp_hdr, sizeof(rsp_hdr)) || !net_read(fd, &rsp, sizeof(rsp)))
            { ::close(fd); return; }
            ::close(fd);

            std::lock_guard lock(mu);
            if (rsp.term > current_term)
            {
                become_follower_locked(rsp.term);
                return;
            }
            if (role == RaftRole::Candidate && rsp.term == term && rsp.vote_granted)
            {
                if (++votes >= quorum)
                    become_leader_locked();
            }
        });
    }

    for (auto &t : threads) t.join();

    // Handle single-node cluster: no peer lambdas ran, but self-vote may already
    // be enough for quorum (e.g. 1-node cluster where quorum == 1).
    {
        std::lock_guard lock(mu);
        if (role == RaftRole::Candidate && votes.load() >= quorum)
            become_leader_locked();
    }

    // Replicate the new leader's no-op without waiting for the next heartbeat.
    send_append_entries_to_all();
}

// ============================================================
//  Heartbeat (leader → followers)
// ============================================================

void RaftNode::heartbeat_loop()
{
    while (!stopped)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        bool is_leader = false;
        {
            std::lock_guard lock(mu);
            is_leader = (role == RaftRole::Leader);
        }
        if (is_leader) send_append_entries_to_all();
    }
}

// ============================================================
//  AppendEntries — leader side
// ============================================================

void RaftNode::become_leader_locked()
{
    if (role != RaftRole::Candidate) return;
    role      = RaftRole::Leader;
    leader_id = static_cast<int32_t>(self.id);
    next_index.assign(peers.size(), last_log_index() + 1);
    match_index.assign(peers.size(), 0);
    last_heartbeat = std::chrono::steady_clock::now();
    printf("[node %u] became leader for term %llu\n",
           self.id, (unsigned long long)current_term);

    // A leader may only commit earlier terms' entries by committing one of its
    // own (Raft §5.4.2), so write one now instead of waiting for a client write.
    LogEntry noop;
    noop.index = last_log_index() + 1;
    noop.term  = current_term;
    noop.op    = Operation::NOOP;
    append_to_log_locked({noop});
    if (peers.empty()) apply_up_to_locked(noop.index);
}

void RaftNode::become_follower_locked(uint64_t term)
{
    if (term > current_term)
    {
        current_term = term;
        voted_for    = -1;
        leader_id    = -1;
        save_persistent_state();
    }
    role = RaftRole::Follower;
    for (auto &[_, waiter] : commit_waiters)
        waiter.promise->set_value(false);
    commit_waiters.clear();
}

void RaftNode::append_to_log_locked(const std::vector<LogEntry> &entries)
{
    persist_or_die([&] { wal.append(entries); });
    log.insert(log.end(), entries.begin(), entries.end());
}

void RaftNode::truncate_log_locked(uint64_t from_index)
{
    persist_or_die([&] { wal.truncate_from(from_index); });
    log.resize(from_index - 1);
}

void RaftNode::send_append_entries_to_all()
{
    size_t n;
    {
        std::lock_guard lock(mu);
        if (role != RaftRole::Leader) return;
        n = peers.size();
    }

    std::vector<std::thread> threads;
    threads.reserve(n);
    for (size_t i = 0; i < n; i++)
        threads.emplace_back([this, i] { send_append_entries_to_peer(i); });
    for (auto &t : threads) t.detach();
}

void RaftNode::send_append_entries_to_peer(size_t idx)
{
    // Snapshot state under the lock.
    uint64_t term, leader_id_snap, prev_idx, prev_term, commit;
    std::vector<LogEntry> entries;
    std::string host;
    uint16_t port;

    {
        std::lock_guard lock(mu);
        if (role != RaftRole::Leader) return;

        term           = current_term;
        leader_id_snap = self.id;
        commit         = commit_index;
        host           = peers[idx].host;
        port           = peers[idx].peer_port;

        prev_idx  = next_index[idx] - 1;
        prev_term = term_at(prev_idx);

        if (next_index[idx] <= last_log_index())
            entries.assign(log.begin() + (long)(next_index[idx] - 1), log.end());
    }

    int fd = connect_to_peer(host, port);
    if (fd < 0) return;

    AppendEntriesReq req{term, leader_id_snap, prev_idx, prev_term,
                         commit, (uint64_t)entries.size()};
    RpcHeader hdr{static_cast<uint32_t>(RpcType::AppendEntries), 0};

    bool ok = net_write(fd, &hdr, sizeof(hdr)) && net_write(fd, &req, sizeof(req));
    for (const auto &e : entries)
        if (ok) ok = write_log_entry(fd, e);

    AppendEntriesRsp rsp{};
    RpcHeader rsp_hdr{};
    if (ok) ok = net_read(fd, &rsp_hdr, sizeof(rsp_hdr));
    if (ok) ok = net_read(fd, &rsp, sizeof(rsp));
    ::close(fd);

    if (!ok) return;

    bool commit_advanced = false;
    {
        std::lock_guard lock(mu);
        if (rsp.term > current_term)
        {
            become_follower_locked(rsp.term);
            return;
        }
        // Ignore replies to requests from an earlier term of ours: the follower's
        // log may have been rewritten since.
        if (role != RaftRole::Leader || current_term != term) return;

        if (rsp.success)
        {
            // Replies can arrive out of order; never move backwards.
            match_index[idx] = std::max(match_index[idx], rsp.match_index);
            next_index[idx]  = match_index[idx] + 1;
            uint64_t prev_commit = commit_index;
            try_advance_commit_locked();
            commit_advanced = (commit_index > prev_commit);
        }
        else
        {
            // Back off: use the follower's match_index hint when available.
            if (rsp.match_index < next_index[idx] - 1)
                next_index[idx] = rsp.match_index + 1;
            else if (next_index[idx] > 1)
                next_index[idx]--;
            next_index[idx] = std::max(next_index[idx], match_index[idx] + 1);
        }
    }

    // If a new commit was made, immediately send a commit-notification heartbeat
    // to all peers so they advance their commit_index without waiting for the
    // next scheduled heartbeat (100 ms).
    if (commit_advanced)
        send_append_entries_to_all();
}

void RaftNode::try_advance_commit_locked()
{
    int total = static_cast<int>(peers.size()) + 1;
    int quorum = total / 2 + 1;

    for (uint64_t n = last_log_index(); n > commit_index; n--)
    {
        if (term_at(n) != current_term) continue;

        int count = 1;  // leader has it
        for (size_t i = 0; i < peers.size(); i++)
            if (match_index[i] >= n) count++;

        if (count >= quorum)
        {
            apply_up_to_locked(n);
            break;
        }
    }
}

void RaftNode::apply_up_to_locked(uint64_t new_commit)
{
    commit_index = std::max(commit_index, new_commit);
    while (last_applied < commit_index)
    {
        last_applied++;
        engine.apply(log[last_applied - 1]);

        auto it = commit_waiters.find(last_applied);
        if (it != commit_waiters.end())
        {
            it->second.promise->set_value(it->second.term == log[last_applied - 1].term);
            commit_waiters.erase(it);
        }
    }
    persist_or_die([&] { wal.mark_committed(commit_index); });
}

// ============================================================
//  AppendEntries — follower side
// ============================================================

AppendEntriesRsp RaftNode::handle_append_entries(const AppendEntriesReq &req,
                                                  const std::vector<LogEntry> &entries)
{
    std::lock_guard lock(mu);

    if (req.term < current_term)
        return {current_term, last_log_index(), 0};

    become_follower_locked(req.term);
    leader_id = static_cast<int32_t>(req.leader_id);
    last_heartbeat = std::chrono::steady_clock::now();

    // Consistency check on prev_log_index / prev_log_term.
    if (req.prev_log_index > 0)
    {
        if (req.prev_log_index > last_log_index())
            return {current_term, last_log_index(), 0};

        if (term_at(req.prev_log_index) != req.prev_log_term)
        {
            // Conflict: truncate back to before the conflicting entry.
            truncate_log_locked(req.prev_log_index);
            return {current_term, last_log_index(), 0};
        }
    }

    // Append / reconcile new entries.
    for (size_t i = 0; i < entries.size(); i++)
        if (entries[i].index != req.prev_log_index + 1 + i)
            return {current_term, last_log_index(), 0};  // malformed request

    size_t first_new = 0;
    while (first_new < entries.size() &&
           entries[first_new].index <= last_log_index() &&
           term_at(entries[first_new].index) == entries[first_new].term)
        first_new++;  // already have this exact entry

    if (first_new < entries.size())
    {
        if (entries[first_new].index <= last_log_index())
            truncate_log_locked(entries[first_new].index);  // conflicting suffix
        append_to_log_locked({entries.begin() + static_cast<long>(first_new), entries.end()});
    }

    // Only this prefix is known to match the leader. Anything we hold beyond it
    // may be left over from an older leader, so it must not be acknowledged.
    uint64_t matched = req.prev_log_index + entries.size();

    // Advance commit_index and apply.
    if (req.leader_commit > commit_index)
    {
        uint64_t new_commit = std::min(req.leader_commit, matched);
        apply_up_to_locked(new_commit);
    }

    return {current_term, matched, 1};
}

// ============================================================
//  RequestVote — receiver
// ============================================================

RequestVoteRsp RaftNode::handle_request_vote(const RequestVoteReq &req)
{
    std::lock_guard lock(mu);

    if (req.term < current_term)
        return {current_term, 0};

    if (req.term > current_term)
        become_follower_locked(req.term);

    if (voted_for >= 0 && voted_for != static_cast<int32_t>(req.candidate_id))
        return {current_term, 0};

    // Candidate's log must be at least as up-to-date as ours.
    bool up_to_date =
        req.last_log_term > last_log_term() ||
        (req.last_log_term == last_log_term() && req.last_log_index >= last_log_index());

    if (!up_to_date)
        return {current_term, 0};

    voted_for = static_cast<int32_t>(req.candidate_id);
    last_heartbeat = std::chrono::steady_clock::now();
    save_persistent_state();
    return {current_term, 1};
}

// ============================================================
//  Peer listener
// ============================================================

void RaftNode::peer_listener_loop()
{
    int server_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) { perror("socket"); return; }

    int opt = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port        = htons(self.peer_port);

    if (bind(server_fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) < 0)
    { perror("bind"); ::close(server_fd); return; }

    listen(server_fd, 16);
    printf("[node %u] peer listener on port %u\n", self.id, self.peer_port);

    while (!stopped)
    {
        int fd = ::accept(server_fd, nullptr, nullptr);
        if (fd < 0) continue;
        std::thread([this, fd] { handle_peer_connection(fd); ::close(fd); }).detach();
    }
    ::close(server_fd);
}

void RaftNode::handle_peer_connection(int fd)
{
    while (true)
    {
        RpcHeader hdr{};
        if (!net_read(fd, &hdr, sizeof(hdr))) return;

        switch (static_cast<RpcType>(hdr.type))
        {
        case RpcType::AppendEntries:
        {
            AppendEntriesReq req{};
            if (!net_read(fd, &req, sizeof(req))) return;

            std::vector<LogEntry> entries(req.entry_count);
            for (auto &e : entries)
                if (!read_log_entry(fd, e)) return;

            auto rsp = handle_append_entries(req, entries);
            RpcHeader rsp_hdr{static_cast<uint32_t>(RpcType::AppendEntriesRsp), sizeof(rsp)};
            net_write(fd, &rsp_hdr, sizeof(rsp_hdr));
            net_write(fd, &rsp, sizeof(rsp));
            break;
        }
        case RpcType::RequestVote:
        {
            RequestVoteReq req{};
            if (!net_read(fd, &req, sizeof(req))) return;

            auto rsp = handle_request_vote(req);
            RpcHeader rsp_hdr{static_cast<uint32_t>(RpcType::RequestVoteRsp), sizeof(rsp)};
            net_write(fd, &rsp_hdr, sizeof(rsp_hdr));
            net_write(fd, &rsp, sizeof(rsp));
            break;
        }
        case RpcType::ReadIndex:
        {
            ReadIndexReq req{};
            if (!net_read(fd, &req, sizeof(req))) return;

            auto rsp = handle_read_index(req);
            RpcHeader rsp_hdr{static_cast<uint32_t>(RpcType::ReadIndexRsp), sizeof(rsp)};
            net_write(fd, &rsp_hdr, sizeof(rsp_hdr));
            net_write(fd, &rsp, sizeof(rsp));
            break;
        }
        default:
            return;
        }
    }
}

// ============================================================
//  Read index (linearizable reads — Raft §6.4)
// ============================================================

// Sends a no-op heartbeat to all peers and waits for a quorum reply.
// Returns true only if this node is confirmed as leader after the round.
bool RaftNode::confirm_leadership_sync()
{
    uint64_t term, leader_snap, prev_idx, prev_term, commit;
    std::vector<NodeConfig> peers_snap;
    {
        std::lock_guard lock(mu);
        if (role != RaftRole::Leader) return false;
        term        = current_term;
        leader_snap = self.id;
        commit      = commit_index;
        prev_idx    = last_log_index();
        prev_term   = last_log_term();
        peers_snap  = peers;
    }

    if (peers_snap.empty()) return true;  // single-node: trivially leader

    int quorum = static_cast<int>(peers_snap.size() + 1) / 2 + 1;
    std::atomic<int> acks{1};  // self counts
    std::vector<std::thread> threads;

    for (const auto &peer : peers_snap)
    {
        threads.emplace_back([&, peer]() {
            int fd = connect_to_peer(peer.host, peer.peer_port);
            if (fd < 0) return;

            AppendEntriesReq req{term, leader_snap, prev_idx, prev_term, commit, 0};
            RpcHeader hdr{static_cast<uint32_t>(RpcType::AppendEntries), 0};
            if (!net_write(fd, &hdr, sizeof(hdr)) || !net_write(fd, &req, sizeof(req)))
            { ::close(fd); return; }

            RpcHeader rsp_hdr{};
            AppendEntriesRsp rsp{};
            if (!net_read(fd, &rsp_hdr, sizeof(rsp_hdr)) || !net_read(fd, &rsp, sizeof(rsp)))
            { ::close(fd); return; }
            ::close(fd);

            if (rsp.success) acks++;
        });
    }

    for (auto &t : threads) t.join();

    std::lock_guard lock(mu);
    return role == RaftRole::Leader && current_term == term && acks.load() >= quorum;
}

// Returns the leader's commit_index after confirming leadership, or 0 on failure.
uint64_t RaftNode::get_leader_read_index()
{
    if (!confirm_leadership_sync()) return 0;
    std::lock_guard lock(mu);
    // Until an entry of our own term commits, commit_index may lag behind what
    // the previous leader committed, and a read could miss it (Raft §6.4).
    if (role != RaftRole::Leader || term_at(commit_index) != current_term) return 0;
    return commit_index;
}

// Contacts the known leader via ReadIndex RPC to get its current commit_index.
// Returns 0 if the leader is unknown or unreachable.
uint64_t RaftNode::get_follower_read_index()
{
    int32_t  lid;
    uint64_t term;
    {
        std::lock_guard lock(mu);
        lid  = leader_id;
        term = current_term;
    }

    if (lid < 0) return 0;

    const NodeConfig *peer_cfg = nullptr;
    for (const auto &p : peers)
        if (static_cast<int32_t>(p.id) == lid) { peer_cfg = &p; break; }
    if (!peer_cfg) return 0;

    int fd = connect_to_peer(peer_cfg->host, peer_cfg->peer_port);
    if (fd < 0) return 0;

    ReadIndexReq req{term};
    RpcHeader hdr{static_cast<uint32_t>(RpcType::ReadIndex), sizeof(req)};
    if (!net_write(fd, &hdr, sizeof(hdr)) || !net_write(fd, &req, sizeof(req)))
    { ::close(fd); return 0; }

    RpcHeader rsp_hdr{};
    ReadIndexRsp rsp{};
    if (!net_read(fd, &rsp_hdr, sizeof(rsp_hdr)) || !net_read(fd, &rsp, sizeof(rsp)))
    { ::close(fd); return 0; }
    ::close(fd);

    return rsp.success ? rsp.read_index : 0;
}

// Spins (5 ms poll) until last_applied >= target, or timeout_ms elapses.
bool RaftNode::wait_until_applied(uint64_t target, int timeout_ms)
{
    auto deadline = std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline)
    {
        {
            std::lock_guard lock(mu);
            if (last_applied >= target) return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return false;
}

// Linearizable GET: obtains the leader's commit_index (read_index) then waits
// for last_applied to reach it before reading from the state machine.
std::pair<bool, std::optional<std::string>> RaftNode::committed_get(const std::string &key)
{
    bool is_leader;
    {
        std::lock_guard lock(mu);
        is_leader = (role == RaftRole::Leader);
    }

    uint64_t read_index = is_leader ? get_leader_read_index()
                                    : get_follower_read_index();
    if (read_index == 0)
        return {false, {}};

    if (!wait_until_applied(read_index, 5000))
        return {false, {}};

    return {true, engine.get(key)};
}

// Handles an incoming ReadIndex RPC from a follower.  The leader confirms its
// own leadership via a quorum heartbeat before returning commit_index.
ReadIndexRsp RaftNode::handle_read_index(const ReadIndexReq &req)
{
    {
        std::lock_guard lock(mu);
        if (req.term > current_term)
        {
            become_follower_locked(req.term);
            return {current_term, 0, 0};
        }
        if (role != RaftRole::Leader)
            return {current_term, 0, 0};
    }

    uint64_t ri = get_leader_read_index();
    std::lock_guard lock(mu);
    return ri ? ReadIndexRsp{current_term, ri, 1}
              : ReadIndexRsp{current_term, 0, 0};
}

// ============================================================
//  Persistent state
// ============================================================

void RaftNode::save_persistent_state()
{
    char path[256];
    snprintf(path, sizeof(path), "data/raft_%u.state", self.id);

    struct { uint64_t term; int32_t voted_for; int32_t _pad; } s{current_term, voted_for, 0};
    persist_or_die([&] { atomic_write_file(path, &s, sizeof(s)); });
}

void RaftNode::load_persistent_state()
{
    char path[256];
    snprintf(path, sizeof(path), "data/raft_%u.state", self.id);

    int fd = open(path, O_RDONLY);
    if (fd < 0)
    {
        if (errno != ENOENT) throw_errno(std::string("open ") + path);
        if (last_log_term() > 0)
            throw std::runtime_error(std::string(path) + " is missing but the log is not empty; "
                                     "refusing to start because this node could vote twice");
        return;
    }

    struct { uint64_t term; int32_t voted_for; int32_t _pad; } s{};
    ssize_t n = ::read(fd, &s, sizeof(s));
    ::close(fd);
    if (n != static_cast<ssize_t>(sizeof(s)) || s.term < last_log_term())
        throw std::runtime_error(std::string(path) + " is damaged; "
                                 "refusing to start because this node could vote twice");
    current_term = s.term;
    voted_for    = s.voted_for;
}
