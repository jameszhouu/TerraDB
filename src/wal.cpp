#include "wal.hpp"
#include "file_utils.hpp"
#include <algorithm>
#include <array>
#include <cstdio>
#include <cstring>
#include <limits>
#include <stdexcept>

namespace
{
constexpr char     FILE_MAGIC[8] = {'T', 'D', 'B', 'W', 'A', 'L', '0', '2'};
constexpr uint32_t COMMIT_MARK   = 0xFFFFFFFFu;  // `op` value of a commit marker

struct RecordHeader
{
    uint64_t index;
    uint64_t term;
    uint32_t op;
    uint32_t key_size;
    uint32_t value_size;
    uint32_t payload_crc;
    uint32_t _pad;
    uint32_t header_crc;  // covers every field above
};
static_assert(sizeof(RecordHeader) == 40);

// Record header of the original format: committed entries only, no checksums.
struct V1Header
{
    uint64_t index;
    uint64_t term;
    uint32_t op;
    uint32_t key_size;
    uint32_t value_size;
    uint32_t _pad;
};
static_assert(sizeof(V1Header) == 32);

uint32_t crc32(const void *buf, size_t len)
{
    static const auto table = [] {
        std::array<uint32_t, 256> t{};
        for (uint32_t i = 0; i < 256; i++)
        {
            uint32_t c = i;
            for (int k = 0; k < 8; k++) c = (c & 1) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
            t[i] = c;
        }
        return t;
    }();
    const auto *p = static_cast<const uint8_t *>(buf);
    uint32_t c = 0xFFFFFFFFu;
    while (len--) c = table[(c ^ *p++) & 0xFF] ^ (c >> 8);
    return ~c;
}

uint32_t header_crc(const RecordHeader &h)
{
    return crc32(&h, offsetof(RecordHeader, header_crc));
}

void encode(std::string &out, const LogEntry &e)
{
    constexpr size_t max = std::numeric_limits<uint32_t>::max();
    if (e.key.size() > max || e.value.size() > max)
        throw std::runtime_error("log entry too large");

    std::string payload = e.key + e.value;
    RecordHeader h{};
    h.index       = e.index;
    h.term        = e.term;
    h.op          = static_cast<uint32_t>(e.op);
    h.key_size    = static_cast<uint32_t>(e.key.size());
    h.value_size  = static_cast<uint32_t>(e.value.size());
    h.payload_crc = crc32(payload.data(), payload.size());
    h.header_crc  = header_crc(h);
    out.append(reinterpret_cast<const char *>(&h), sizeof(h));
    out += payload;
}

std::string encode_mark(uint64_t index)
{
    RecordHeader h{};
    h.index      = index;
    h.op         = COMMIT_MARK;
    h.header_crc = header_crc(h);
    return {reinterpret_cast<const char *>(&h), sizeof(h)};
}

std::string read_file(int fd)
{
    std::string data;
    std::vector<char> buf(1 << 16);
    while (true)
    {
        ssize_t n = ::read(fd, buf.data(), buf.size());
        if (n < 0)
        {
            if (errno == EINTR) continue;
            throw_errno("read WAL");
        }
        if (n == 0) return data;
        data.append(buf.data(), static_cast<size_t>(n));
    }
}
} // namespace

WAL::WAL(std::string path_) : path(std::move(path_))
{
    try
    {
        recover();
    }
    catch (...)
    {
        if (fd >= 0) ::close(fd);
        throw;
    }
}

WAL::~WAL()
{
    if (fd >= 0) ::close(fd);
}

void WAL::recover()
{
    fd = ::open(path.c_str(), O_RDWR | O_APPEND | O_CREAT, 0644);
    if (fd < 0) throw_errno("open " + path);

    std::string data = read_file(fd);
    size_t magic_part = std::min(data.size(), sizeof(FILE_MAGIC));
    if (memcmp(data.data(), FILE_MAGIC, magic_part) != 0)
    {
        upgrade_v1(data);
        return;
    }
    if (data.size() < sizeof(FILE_MAGIC))
    {
        // New file, or a crash while creating one.
        if (::ftruncate(fd, 0) != 0) throw_errno("truncate " + path);
        write_all(fd, FILE_MAGIC, sizeof(FILE_MAGIC));
        durable_sync(fd);
        sync_parent_dir(path);
        end = sizeof(FILE_MAGIC);
        return;
    }

    size_t pos = sizeof(FILE_MAGIC);
    auto corrupt = [&](const char *why) {
        throw std::runtime_error(path + ": " + why + " at offset " + std::to_string(pos) +
                                 "; refusing to start because acknowledged writes "
                                 "may follow the damage");
    };
    // An interrupted append can leave a file extended but not yet filled in.
    auto zeros_from = [&](size_t from) {
        return data.find_first_not_of('\0', from) == std::string::npos;
    };

    while (data.size() - pos >= sizeof(RecordHeader))
    {
        RecordHeader h;
        memcpy(&h, data.data() + pos, sizeof(h));
        if (h.header_crc != header_crc(h))
        {
            if (zeros_from(pos)) break;
            corrupt("damaged record header");
        }

        size_t body  = pos + sizeof(h);
        size_t bytes = static_cast<size_t>(h.key_size) + h.value_size;
        if (data.size() - body < bytes) break;  // torn append
        if (crc32(data.data() + body, bytes) != h.payload_crc)
        {
            if (zeros_from(body + bytes)) break;  // torn append
            corrupt("checksum mismatch");
        }

        if (h.op == COMMIT_MARK)
        {
            if (h.index > recovered.size()) corrupt("commit marker past end of log");
            commit_mark = std::max(commit_mark, h.index);
        }
        else
        {
            if (h.index != recovered.size() + 1) corrupt("log index out of sequence");
            offsets.push_back(pos);
            recovered.push_back({h.index, h.term, static_cast<Operation>(h.op),
                                 data.substr(body, h.key_size),
                                 data.substr(body + h.key_size, h.value_size)});
        }
        pos = body + bytes;
    }

    if (pos < data.size())
    {
        fprintf(stderr, "[wal] %s: dropping %zu bytes of an incomplete write\n",
                path.c_str(), data.size() - pos);
        if (::ftruncate(fd, static_cast<off_t>(pos)) != 0) throw_errno("truncate " + path);
    }
    // A killed process may have left complete records that were never flushed.
    // We are about to rely on them, so flush them now.
    durable_sync(fd);
    end = pos;
}

void WAL::upgrade_v1(const std::string &data)
{
    size_t pos = 0;
    std::string out(FILE_MAGIC, sizeof(FILE_MAGIC));
    while (data.size() - pos >= sizeof(V1Header))
    {
        V1Header h;
        memcpy(&h, data.data() + pos, sizeof(h));
        size_t body  = pos + sizeof(h);
        size_t bytes = static_cast<size_t>(h.key_size) + h.value_size;
        // The old format has no checksums; the sequence number is the only check.
        if (h.index != recovered.size() + 1 || data.size() - body < bytes) break;

        // Old servers logged unknown client operations; they had no effect.
        auto op = h.op <= static_cast<uint32_t>(Operation::DELETE)
                      ? static_cast<Operation>(h.op) : Operation::NOOP;
        recovered.push_back({h.index, h.term, op, data.substr(body, h.key_size),
                             data.substr(body + h.key_size, h.value_size)});
        offsets.push_back(out.size());
        encode(out, recovered.back());
        pos = body + bytes;
    }
    if (recovered.empty() && data.size() >= sizeof(V1Header))
        throw std::runtime_error(path + ": not a terradb WAL");

    commit_mark = recovered.size();
    out += encode_mark(commit_mark);

    std::string backup = path + ".v1.bak";
    if (::link(path.c_str(), backup.c_str()) != 0 && errno != EEXIST)
        throw_errno("back up " + path);
    atomic_write_file(path, out.data(), out.size());
    ::close(fd);
    fd = ::open(path.c_str(), O_RDWR | O_APPEND);
    if (fd < 0) throw_errno("open " + path);
    end = out.size();

    fprintf(stderr, "[wal] upgraded %s: %zu entries (original kept as %s)\n",
            path.c_str(), recovered.size(), backup.c_str());
    if (pos < data.size())
        fprintf(stderr, "[wal] warning: %zu unreadable bytes at the end were not carried over\n",
                data.size() - pos);
}

void WAL::append(const std::vector<LogEntry> &entries)
{
    if (entries.empty()) return;
    std::string out;
    for (const auto &e : entries)
    {
        if (e.index != offsets.size() + 1)
            throw std::logic_error("WAL append out of sequence");
        offsets.push_back(end + out.size());
        encode(out, e);
    }
    write_all(fd, out.data(), out.size());
    durable_sync(fd);
    end += out.size();
}

void WAL::truncate_from(uint64_t index)
{
    if (index == 0 || index > offsets.size()) return;
    if (index <= commit_mark)
        throw std::logic_error("refusing to truncate committed entries");
    end = offsets[index - 1];
    if (::ftruncate(fd, static_cast<off_t>(end)) != 0) throw_errno("truncate " + path);
    durable_sync(fd);
    offsets.resize(index - 1);
}

void WAL::mark_committed(uint64_t index)
{
    if (index <= commit_mark) return;
    std::string out = encode_mark(index);
    write_all(fd, out.data(), out.size());
    end += out.size();
    commit_mark = index;
}
