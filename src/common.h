#pragma once
// Pieces shared by the node, the load balancer and the tools.
//
// - Entry: a value with its version. Conflicts are settled by
//   last-writer-wins: the higher (timestamp, origin node id) wins everywhere,
//   so every node ends with the same value whatever order updates arrive in.
// - FNV-1a hashing: picks a key's bucket and fingerprints entries for the
//   anti-entropy digests.

#include <cstdint>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

namespace kv {

constexpr int kBuckets = 64; // the key space is cut into this many buckets for anti-entropy

int64_t wallMs();   // wall clock, for version timestamps
int64_t steadyMs(); // monotonic clock, for measuring durations
void sleepMs(int64_t ms);

uint64_t fnv1a(std::string_view data);
inline int bucketOf(std::string_view key) { return static_cast<int>(fnv1a(key) % kBuckets); }
std::string hex64(uint64_t v);

struct Entry {
    std::string value;
    bool deleted = false; // a tombstone, kept so that the delete wins
    uint64_t ts = 0;      // hybrid timestamp in ms, see Node::nextTs
    std::string origin;   // id of the node that accepted the write

    bool newerThan(const Entry& o) const { return std::tie(ts, origin) > std::tie(o.ts, o.origin); }
    uint64_t fingerprint(const std::string& key) const;
};

// On the wire an entry is 5 strings: key, value, deleted (0/1), ts, origin.
constexpr size_t kEntryFields = 5;
void appendEntry(std::vector<std::string>& out, const std::string& key, const Entry& e);
bool readEntry(const std::vector<std::string>& in, size_t at, std::string& key, Entry& e);

bool parseInt(std::string_view s, long long& v);
std::vector<std::string> split(std::string_view s, char sep); // empty parts are dropped

} // namespace kv
