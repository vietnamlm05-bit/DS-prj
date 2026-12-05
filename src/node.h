#pragma once
// A data node. Every node keeps a full copy of the data.
//
// A client write (put / delete) is applied locally and acknowledged at once;
// the other nodes learn it later (weak, eventual consistency) in two ways:
//
// 1. Gossip (rumor spreading). A new update becomes a "rumor". Every
//    gossipMs the node sends all its rumors to `fanout` random peers, and
//    each rumor is sent for `rounds` rounds. A peer for which an update is
//    new makes it its own rumor, so it spreads like an epidemic.
// 2. Anti-entropy. Every syncMs the node compares a digest with one random
//    peer: one fingerprint per bucket of keys (64 buckets). For the buckets
//    that differ both sides exchange their entries. This repairs whatever
//    gossip missed, e.g. a node that was down or restarted empty.
//
// Conflicts are settled by last-writer-wins on (timestamp, origin id).
//
// RPC methods: get put delete (client API), ping gossip digest sync stats.

#include <array>
#include <condition_variable>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "common.h"
#include "rpc.h"

namespace kv {

struct NodeConfig {
    std::string id = "n1";
    std::string host = "127.0.0.1";
    uint16_t port = 0; // 0 = any free port (tests)
    std::vector<std::string> peers; // host:port of the other nodes
    int fanout = 2;      // peers each gossip round goes to
    int rounds = 3;      // gossip rounds per rumor (0 = no gossip)
    int gossipMs = 100;
    int syncMs = 1000;   // anti-entropy interval (0 = off)
};

class Node {
public:
    explicit Node(NodeConfig config) : config_(std::move(config)) {}
    ~Node() { stop(); }

    bool listen(std::string& error); // bind the port (port() is known after this)
    void start();                    // serve RPCs and run the background loops
    void stop();
    uint16_t port() const { return server_.port(); }
    std::string address() const { return config_.host + ":" + std::to_string(port()); }
    void setPeers(std::vector<std::string> peers) { config_.peers = std::move(peers); } // before start()

    // Local operations, also used directly by the tests.
    bool apply(const std::string& key, const Entry& entry); // true if newer than ours
    void write(const std::string& key, const std::string& value, bool deleted);
    bool get(const std::string& key, std::string& value);
    std::string digestHash();

private:
    rpc::Reply handle(const std::string& method, const rpc::Strings& args);
    bool merge(const std::string& key, const Entry& entry); // apply() with mutex_ held
    uint64_t nextTs();
    void gossipRound(std::unordered_map<std::string, rpc::Client>& clients);
    void syncRound(std::unordered_map<std::string, rpc::Client>& clients);
    void loop(int intervalMs, void (Node::*round)(std::unordered_map<std::string, rpc::Client>&));

    NodeConfig config_;
    rpc::Server server_;
    std::mutex mutex_; // guards everything below
    std::array<std::unordered_map<std::string, Entry>, kBuckets> data_;
    std::array<uint64_t, kBuckets> digests_{}; // XOR of the entry fingerprints of each bucket
    long long live_ = 0;                       // keys that are not tombstones
    uint64_t clock_ = 0;                       // the highest timestamp seen
    std::unordered_map<std::string, int> rumors_; // key -> rounds it is still gossiped
    std::unordered_map<std::string, int64_t> skipUntil_; // peer -> steadyMs; used by the gossip thread only
    bool stopping_ = false;
    std::condition_variable wake_; // wakes the loops at stop()
    std::vector<std::thread> threads_;
};

} // namespace kv
