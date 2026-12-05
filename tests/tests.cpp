// Tests: ./build/kv_tests [name-prefix]
//
// A tiny runner: TEST(name) registers a function, CHECK records a failure
// and goes on. The cluster tests run real nodes and a load balancer inside
// this process, each on a free port, talking RPC over localhost.

#include <sys/socket.h>
#include <unistd.h>

#include <cstdio>
#include <functional>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "lb.h"
#include "node.h"

using namespace kv;

namespace {

struct Test {
    const char* name;
    void (*fn)();
};
std::vector<Test>& tests() {
    static std::vector<Test> all;
    return all;
}
int failures = 0;

#define TEST(name)                                                         \
    void name();                                                           \
    const bool name##_registered = (tests().push_back({#name, name}), true); \
    void name()
#define CHECK(cond)                                                          \
    do {                                                                     \
        if (!(cond)) {                                                       \
            ++failures;                                                      \
            std::printf("    FAILED %s:%d: %s\n", __FILE__, __LINE__, #cond); \
        }                                                                    \
    } while (0)

bool waitFor(const std::function<bool()>& condition, int timeoutMs = 5000) {
    for (const int64_t end = steadyMs() + timeoutMs; steadyMs() < end; sleepMs(20)) {
        if (condition()) return true;
    }
    return condition();
}

// N nodes + a load balancer on free ports.
class Cluster {
public:
    // extraPeers: addresses every node also gossips with (e.g. a peer that never answers).
    explicit Cluster(int n = 5, NodeConfig base = {}, std::vector<std::string> extraPeers = {})
        : base_(std::move(base)), extraPeers_(std::move(extraPeers)) {
        for (int i = 0; i < n; ++i) nodes_.push_back(makeNode(i, 0));
        for (auto& node : nodes_) addrs_.push_back(node->address());
        for (int i = 0; i < n; ++i) startNode(i);
        lb_ = std::make_unique<LoadBalancer>(addrs_, 100);
        std::string error;
        CHECK(lb_->listen("127.0.0.1", 0, error));
        lb_->start();
        lbAddr_ = "127.0.0.1:" + std::to_string(lb_->port());
    }

    rpc::Reply lb(const std::string& method, const rpc::Strings& args = {}) { return rpc::Client(lbAddr_).call(method, args); }
    rpc::Reply node(size_t i, const std::string& method, const rpc::Strings& args = {}) {
        return rpc::Client(addrs_[i]).call(method, args);
    }
    bool has(size_t i, const std::string& key, const std::string& value) {
        const rpc::Reply r = node(i, "get", {key});
        return r.ok && r.values[0] == "1" && r.values[1] == value;
    }
    bool everywhere(const std::string& key, const std::string& value, size_t count = 0) {
        for (size_t i = 0; i < (count ? count : addrs_.size()); ++i) {
            if (!has(i, key, value)) return false;
        }
        return true;
    }
    bool converged() {
        std::set<std::string> digests;
        for (size_t i = 0; i < addrs_.size(); ++i) {
            const rpc::Reply r = node(i, "stats");
            if (!r.ok) return false;
            digests.insert(r.values[3]);
        }
        return digests.size() == 1;
    }
    void stopNode(size_t i) { nodes_[i]->stop(); }
    void restartNode(size_t i) { // a fresh, empty node on the same port
        nodes_[i] = makeNode(static_cast<int>(i), nodes_[i]->port());
        startNode(static_cast<int>(i));
    }
    size_t size() const { return addrs_.size(); }

private:
    std::unique_ptr<Node> makeNode(int i, uint16_t port) {
        NodeConfig c = base_;
        c.id = "n" + std::to_string(i + 1);
        c.port = port;
        auto node = std::make_unique<Node>(c);
        std::string error;
        CHECK(node->listen(error));
        return node;
    }
    void startNode(int i) {
        std::vector<std::string> peers = extraPeers_;
        for (size_t j = 0; j < addrs_.size(); ++j) {
            if (static_cast<int>(j) != i) peers.push_back(addrs_[j]);
        }
        nodes_[static_cast<size_t>(i)]->setPeers(peers);
        nodes_[static_cast<size_t>(i)]->start();
    }

    NodeConfig base_;
    std::vector<std::string> extraPeers_;
    std::vector<std::unique_ptr<Node>> nodes_;
    std::vector<std::string> addrs_;
    std::unique_ptr<LoadBalancer> lb_;
    std::string lbAddr_;
};

Entry entry(const std::string& value, uint64_t ts, const std::string& origin, bool deleted = false) {
    Entry e;
    e.value = value;
    e.ts = ts;
    e.origin = origin;
    e.deleted = deleted;
    return e;
}

NodeConfig config(int rounds, int gossipMs, int syncMs) {
    NodeConfig c;
    c.rounds = rounds;
    c.gossipMs = gossipMs;
    c.syncMs = syncMs;
    return c;
}

// --- units ------------------------------------------------------------------------

TEST(fnv1a_reference_values) {
    CHECK(fnv1a("") == 0xcbf29ce484222325ULL);
    CHECK(fnv1a("a") == 0xaf63dc4c8601ec8cULL);
    CHECK(hex64(255) == "00000000000000ff");
}

TEST(bucket_in_range) {
    for (int i = 0; i < 1000; ++i) {
        const int b = bucketOf("key:" + std::to_string(i));
        CHECK(b >= 0 && b < kBuckets);
    }
}

TEST(rpc_frame_round_trip) {
    int fds[2];
    CHECK(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
    const rpc::Strings sent = {"put", "", std::string("a\0b", 3), std::string(1 << 20, 'x')};
    std::thread writer([&] { CHECK(rpc::writeFrame(fds[1], sent)); }); // bigger than the socket buffer
    rpc::Strings got;
    CHECK(rpc::readFrame(fds[0], got));
    writer.join();
    CHECK(got == sent);
    ::close(fds[0]);
    ::close(fds[1]);
}

TEST(entry_wire_round_trip) {
    rpc::Strings wire;
    appendEntry(wire, "k", entry("v", 1733000000123ULL, "n1"));
    appendEntry(wire, "gone", entry("", 5, "n2", true));
    std::string key;
    Entry e;
    CHECK(readEntry(wire, 0, key, e) && key == "k" && e.value == "v" && e.ts == 1733000000123ULL && e.origin == "n1" && !e.deleted);
    CHECK(readEntry(wire, kEntryFields, key, e) && key == "gone" && e.deleted);
    CHECK(!readEntry(wire, 2 * kEntryFields, key, e));
}

TEST(last_writer_wins_order) {
    Node n(NodeConfig{});
    CHECK(n.apply("k", entry("old", 10, "n2")));
    CHECK(n.apply("k", entry("new", 11, "n1")));
    CHECK(!n.apply("k", entry("late", 10, "n9"))); // older: ignored
    CHECK(n.apply("k", entry("tie", 11, "n2")));   // same timestamp: the higher node id wins
    std::string v;
    CHECK(n.get("k", v) && v == "tie");
}

TEST(digest_independent_of_arrival_order) {
    Node a(NodeConfig{}), b(NodeConfig{});
    const std::vector<std::pair<std::string, Entry>> updates = {
        {"x", entry("1", 1, "n1")}, {"y", entry("2", 2, "n1")}, {"x", entry("3", 3, "n2")}};
    for (const auto& [k, e] : updates) a.apply(k, e);
    for (auto it = updates.rbegin(); it != updates.rend(); ++it) b.apply(it->first, it->second);
    CHECK(a.digestHash() == b.digestHash());
}

TEST(clock_moves_past_seen_timestamps) {
    Node n(NodeConfig{});
    n.apply("k", entry("peer", static_cast<uint64_t>(wallMs()) + 60000, "n2")); // a peer with a fast clock
    n.write("k", "mine", false); // happened after: must still win
    std::string v;
    CHECK(n.get("k", v) && v == "mine");
}

// --- cluster ----------------------------------------------------------------------

TEST(put_get_delete_through_lb) {
    Cluster c;
    CHECK(c.lb("put", {"user:1", "alice"}).ok);
    CHECK(waitFor([&] { return c.everywhere("user:1", "alice"); }));
    const rpc::Reply r = c.lb("get", {"user:1"});
    CHECK(r.ok && r.values[0] == "1" && r.values[1] == "alice");
    CHECK(c.lb("delete", {"user:1"}).ok);
    CHECK(waitFor([&] {
        for (size_t i = 0; i < c.size(); ++i) {
            if (c.node(i, "get", {"user:1"}).values[0] != "0") return false;
        }
        return true;
    }));
}

TEST(lb_spreads_requests_over_nodes) {
    Cluster c;
    std::set<std::string> served;
    for (int i = 0; i < 10; ++i) served.insert(c.lb("put", {"k" + std::to_string(i), "v"}).values.at(0));
    CHECK(served == std::set<std::string>({"n1", "n2", "n3", "n4", "n5"}));
}

TEST(write_reaches_every_node_by_gossip) {
    Cluster c(5, config(3, 100, 0)); // anti-entropy off: gossip only
    CHECK(c.node(0, "put", {"k", "v"}).ok);
    CHECK(waitFor([&] { return c.everywhere("k", "v"); }, 3000));
}

TEST(reads_can_be_stale) {
    // Weak consistency: right after a write, the other nodes may not have it yet.
    Cluster c(5, config(3, 1000, 0));
    CHECK(c.node(0, "put", {"k", "v"}).ok);
    CHECK(!c.everywhere("k", "v"));
    CHECK(waitFor([&] { return c.everywhere("k", "v"); }, 5000));
}

TEST(concurrent_writes_converge_to_one_value) {
    Cluster c;
    for (size_t i = 0; i < c.size(); ++i) c.node(i, "put", {"k", "from-" + std::to_string(i)});
    CHECK(waitFor([&] { return c.converged(); }));
    std::set<std::string> values;
    for (size_t i = 0; i < c.size(); ++i) values.insert(c.node(i, "get", {"k"}).values.at(1));
    CHECK(values.size() == 1);
}

TEST(delete_wins_over_older_put) {
    Cluster c;
    c.node(0, "put", {"k", "v"});
    CHECK(waitFor([&] { return c.converged(); }));
    c.node(1, "delete", {"k"});
    CHECK(waitFor([&] { return c.converged(); }));
    for (size_t i = 0; i < c.size(); ++i) CHECK(c.node(i, "get", {"k"}).values.at(0) == "0");
}

TEST(lb_skips_a_dead_node) {
    Cluster c;
    c.stopNode(2);
    for (int i = 0; i < 20; ++i) { // no request fails, none is served by n3
        const rpc::Reply r = c.lb("put", {"k" + std::to_string(i), "v"});
        CHECK(r.ok && r.values.at(0) != "n3");
    }
    CHECK(waitFor([&] { // "nodes" = address, up (1/0), address, up, ...
        const rpc::Reply r = c.lb("nodes");
        std::string ups;
        for (size_t i = 1; r.ok && i < r.values.size(); i += 2) ups += r.values[i];
        return ups == "11011";
    }));
}

TEST(restarted_node_catches_up_by_anti_entropy) {
    Cluster c(5, config(0, 100, 200)); // no gossip: only anti-entropy
    for (int i = 0; i < 300; ++i) c.lb("put", {"k" + std::to_string(i), "v" + std::to_string(i)});
    CHECK(waitFor([&] { return c.converged(); }, 10000));
    c.stopNode(4);
    c.lb("put", {"while-down", "x"});
    c.restartNode(4);
    CHECK(waitFor([&] { return c.converged(); }, 10000));
    CHECK(c.node(4, "stats").values.at(1) == "301");
}

TEST(dead_peer_does_not_stop_gossip) {
    Cluster c(5, config(3, 100, 0));
    c.stopNode(4); // gossip to it fails, the others still get the update
    c.node(0, "put", {"k", "v"});
    CHECK(waitFor([&] { return c.everywhere("k", "v", 4); }, 3000));
}

// A frozen peer (SIGSTOP) accepts connections but never answers, so every
// call to it waits for the timeout. Gossip must leave it out, or spreading
// slows to about a second per write.
TEST(frozen_peer_does_not_slow_gossip) {
    rpc::Server silent; // listens, never accepts: connect works, no reply ever comes
    std::string error;
    CHECK(silent.listen("127.0.0.1", 0, error));
    Cluster c(5, config(3, 100, 0), {"127.0.0.1:" + std::to_string(silent.port())});
    const int64_t start = steadyMs();
    for (int i = 0; i < 10; ++i) {
        const std::string key = "k" + std::to_string(i);
        c.node(static_cast<size_t>(i) % c.size(), "put", {key, "v"});
        CHECK(waitFor([&] { return c.everywhere(key, "v"); }, 3000));
    }
    const int64_t elapsed = steadyMs() - start;
    std::printf("(10 writes spread in %lld ms) ", static_cast<long long>(elapsed));
    CHECK(elapsed < 5000); // about 10 x 1 s or more without the skip
}

TEST(rpc_errors_are_reported) {
    Cluster c(5);
    CHECK(!c.node(0, "nosuchmethod").ok);
    CHECK(!c.node(0, "put", {"only-key"}).ok);
    const rpc::Reply r = rpc::Client("127.0.0.1:1", 200).call("ping"); // nobody listens there
    CHECK(!r.ok && r.ioError);
}

} // namespace

int main(int argc, char** argv) {
    const std::string prefix = argc > 1 ? argv[1] : "";
    int run = 0;
    for (const Test& t : tests()) {
        if (std::string(t.name).rfind(prefix, 0) != 0) continue;
        const int before = failures;
        std::printf("%-45s", t.name);
        std::fflush(stdout);
        const int64_t start = steadyMs();
        t.fn();
        std::printf("%s (%lld ms)\n", failures == before ? "ok" : "FAILED", static_cast<long long>(steadyMs() - start));
        ++run;
    }
    std::printf("%d tests, %s\n", run, failures ? "FAILURES" : "all passed");
    return failures ? 1 : 0;
}
