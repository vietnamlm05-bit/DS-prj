#include "node.h"

#include <algorithm>
#include <random>

namespace kv {

namespace {

std::mt19937_64& rng() {
    thread_local std::mt19937_64 gen(std::random_device{}());
    return gen;
}

} // namespace

bool Node::listen(std::string& error) { return server_.listen(config_.host, config_.port, error); }

void Node::start() {
    server_.start([this](const std::string& method, const rpc::Strings& args) { return handle(method, args); });
    if (config_.rounds > 0 && config_.gossipMs > 0) threads_.emplace_back([this] { loop(config_.gossipMs, &Node::gossipRound); });
    if (config_.syncMs > 0) threads_.emplace_back([this] { loop(config_.syncMs, &Node::syncRound); });
}

void Node::stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    wake_.notify_all();
    for (std::thread& t : threads_) t.join();
    threads_.clear();
    server_.stop();
}

// --- local state ------------------------------------------------------------------

// Hybrid timestamp: wall clock in ms, but always above every timestamp seen,
// so a write that follows another (even one from a node with a faster clock)
// gets a higher version. mutex_ held.
uint64_t Node::nextTs() {
    clock_ = std::max<uint64_t>(static_cast<uint64_t>(wallMs()), clock_ + 1);
    return clock_;
}

// Keeps the entry if it is newer than ours. mutex_ held.
bool Node::merge(const std::string& key, const Entry& entry) {
    const int b = bucketOf(key);
    auto& bucket = data_[static_cast<size_t>(b)];
    const auto it = bucket.find(key);
    if (it != bucket.end()) {
        if (!entry.newerThan(it->second)) return false;
        digests_[static_cast<size_t>(b)] ^= it->second.fingerprint(key);
        live_ -= !it->second.deleted;
    }
    digests_[static_cast<size_t>(b)] ^= entry.fingerprint(key);
    live_ += !entry.deleted;
    bucket[key] = entry;
    clock_ = std::max(clock_, entry.ts);
    return true;
}

bool Node::apply(const std::string& key, const Entry& entry) {
    std::lock_guard<std::mutex> lock(mutex_);
    return merge(key, entry);
}

void Node::write(const std::string& key, const std::string& value, bool deleted) {
    std::lock_guard<std::mutex> lock(mutex_);
    Entry e;
    e.value = deleted ? "" : value;
    e.deleted = deleted;
    e.ts = nextTs();
    e.origin = config_.id;
    merge(key, e);
    if (config_.rounds > 0) rumors_[key] = config_.rounds; // it becomes a rumor
}

bool Node::get(const std::string& key, std::string& value) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto& bucket = data_[static_cast<size_t>(bucketOf(key))];
    const auto it = bucket.find(key);
    if (it == bucket.end() || it->second.deleted) return false;
    value = it->second.value;
    return true;
}

// One hash of the whole digest: equal on two nodes = the same data.
std::string Node::digestHash() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::string all;
    for (uint64_t d : digests_) all += hex64(d);
    return hex64(fnv1a(all));
}

// --- RPC methods ----------------------------------------------------------------

rpc::Reply Node::handle(const std::string& method, const rpc::Strings& args) {
    // Client API: what the load balancer forwards.
    if (method == "get" && args.size() == 1) {
        std::string value;
        const bool found = get(args[0], value);
        return rpc::Reply::success({found ? "1" : "0", value, config_.id}); // found, value, node that served
    }
    if ((method == "put" && args.size() == 2) || (method == "delete" && args.size() == 1)) {
        write(args[0], method == "put" ? args[1] : "", method == "delete");
        return rpc::Reply::success({config_.id});
    }
    // Peer API.
    if (method == "ping") return rpc::Reply::success({config_.id});
    if (method == "gossip") { // rumors from a peer: what is new here is spread further
        std::lock_guard<std::mutex> lock(mutex_);
        std::string key;
        Entry e;
        for (size_t at = 0; readEntry(args, at, key, e); at += kEntryFields) {
            if (merge(key, e) && config_.rounds > 0) rumors_[key] = config_.rounds;
        }
        return rpc::Reply::success();
    }
    if (method == "digest") {
        std::lock_guard<std::mutex> lock(mutex_);
        rpc::Strings out;
        for (uint64_t d : digests_) out.push_back(hex64(d));
        return rpc::Reply::success(out);
    }
    if (method == "sync") { // args: count, bucket ids..., entries. Returns our entries of those buckets, then merges theirs.
        long long count = 0;
        if (args.empty() || !parseInt(args[0], count) || count < 0 || static_cast<size_t>(count) + 1 > args.size()) {
            return rpc::Reply::failure("bad sync request");
        }
        std::lock_guard<std::mutex> lock(mutex_);
        rpc::Strings mine;
        for (long long i = 1; i <= count; ++i) {
            long long b = -1;
            if (!parseInt(args[static_cast<size_t>(i)], b) || b < 0 || b >= kBuckets) return rpc::Reply::failure("bad bucket");
            for (const auto& [key, e] : data_[static_cast<size_t>(b)]) appendEntry(mine, key, e);
        }
        std::string key;
        Entry e;
        for (size_t at = static_cast<size_t>(count) + 1; readEntry(args, at, key, e); at += kEntryFields) merge(key, e);
        return rpc::Reply::success(mine);
    }
    if (method == "stats") { // id, live keys, entries (with tombstones), digest hash
        const std::string hash = digestHash();
        std::lock_guard<std::mutex> lock(mutex_);
        size_t entries = 0;
        for (const auto& bucket : data_) entries += bucket.size();
        return rpc::Reply::success({config_.id, std::to_string(live_), std::to_string(entries), hash});
    }
    return rpc::Reply::failure("unknown method or wrong arguments: " + method);
}

// --- background loops -------------------------------------------------------------

void Node::loop(int intervalMs, void (Node::*round)(std::unordered_map<std::string, rpc::Client>&)) {
    std::unordered_map<std::string, rpc::Client> clients; // this thread's connections to the peers
    std::unique_lock<std::mutex> lock(mutex_);
    while (!wake_.wait_for(lock, std::chrono::milliseconds(intervalMs), [this] { return stopping_; })) {
        lock.unlock();
        (this->*round)(clients);
        lock.lock();
    }
}

// The calling thread's connection to `peer` with this timeout.
static rpc::Client& clientFor(std::unordered_map<std::string, rpc::Client>& clients, const std::string& peer, int timeoutMs) {
    const std::string key = peer + "/" + std::to_string(timeoutMs);
    auto it = clients.find(key);
    if (it == clients.end()) it = clients.emplace(key, rpc::Client(peer, timeoutMs)).first;
    return it->second;
}

// Sends every rumor to `fanout` random peers; each rumor lives `rounds` rounds.
// A peer that did not answer (dead, or frozen: then every call waits for
// the timeout) is left out for 2 s, so it does not slow the spreading; a
// short timeout keeps that wait small. Anti-entropy catches it up later.
void Node::gossipRound(std::unordered_map<std::string, rpc::Client>& clients) {
    rpc::Strings items;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto it = rumors_.begin(); it != rumors_.end();) {
            appendEntry(items, it->first, data_[static_cast<size_t>(bucketOf(it->first))][it->first]);
            it = --it->second <= 0 ? rumors_.erase(it) : std::next(it);
        }
    }
    if (items.empty() || config_.peers.empty()) return;
    const int64_t now = steadyMs();
    std::vector<std::string> targets;
    for (const std::string& peer : config_.peers) {
        if (skipUntil_[peer] <= now) targets.push_back(peer);
    }
    if (targets.empty()) targets = config_.peers; // all failing: try them anyway
    std::shuffle(targets.begin(), targets.end(), rng());
    targets.resize(std::min<size_t>(targets.size(), static_cast<size_t>(config_.fanout)));
    for (const std::string& peer : targets) {
        if (clientFor(clients, peer, 300).call("gossip", items).ioError) skipUntil_[peer] = steadyMs() + 2000;
    }
}

// Compares bucket digests with one random peer and exchanges the buckets that differ.
void Node::syncRound(std::unordered_map<std::string, rpc::Client>& clients) {
    if (config_.peers.empty()) return;
    const std::string& peer = config_.peers[rng()() % config_.peers.size()];
    const rpc::Reply theirs = clientFor(clients, peer, 1000).call("digest"); // small: a short timeout
    if (!theirs.ok || theirs.values.size() != kBuckets) return;
    rpc::Strings request = {""}; // [count, bucket ids..., our entries]
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (int b = 0; b < kBuckets; ++b) {
            if (hex64(digests_[static_cast<size_t>(b)]) != theirs.values[static_cast<size_t>(b)]) request.push_back(std::to_string(b));
        }
        request[0] = std::to_string(request.size() - 1);
        if (request.size() == 1) return; // same data
        for (size_t i = 1, n = request.size(); i < n; ++i) {
            for (const auto& [key, e] : data_[std::stoul(request[i])]) appendEntry(request, key, e);
        }
    }
    const rpc::Reply back = clientFor(clients, peer, 10000).call("sync", request); // may carry the whole data set
    if (!back.ok) return;
    std::lock_guard<std::mutex> lock(mutex_);
    std::string key;
    Entry e;
    for (size_t at = 0; readEntry(back.values, at, key, e); at += kEntryFields) merge(key, e);
}

} // namespace kv
