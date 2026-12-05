// kvbench: measurements for the experiments (run_experiments.sh calls these).
//
//   kvbench fill        --lb A --keys N [--clients C]
//   kvbench load        --lb A --clients C --seconds S [--reads 0.5] [--keys N]
//   kvbench stale       --lb A --delays 0,10,50,... [--samples N]
//   kvbench propagation --nodes A,B,... [--keys N]
//   kvbench recovery    --nodes A,B,... --node X
//   kvbench conflict    --nodes A,B,... [--keys N]
//
// Every command appends CSV rows to --out (with a header if the file is
// new), tagged with --label, and prints a short summary.
#include <algorithm>
#include <atomic>
#include <cstdio>
#include <fstream>
#include <functional>
#include <random>
#include <set>
#include <thread>

#include "options.h"
#include "rpc.h"

using namespace kv;

namespace {

struct Args {
    std::string lb, label, out, node, delays;
    std::vector<std::string> nodes;
    long long keys, clients, samples;
    double seconds, reads;
};

void writeRows(const Args& a, const std::string& header, const std::vector<std::string>& rows) {
    if (a.out.empty()) return;
    const bool fresh = !std::ifstream(a.out).good();
    std::ofstream f(a.out, std::ios::app);
    if (fresh) f << header << "\n";
    for (const std::string& r : rows) f << a.label << "," << r << "\n";
}

void runThreads(long long n, const std::function<void(long long)>& work) {
    std::vector<std::thread> threads;
    for (long long i = 0; i < n; ++i) threads.emplace_back(work, i);
    for (std::thread& t : threads) t.join();
}

double nowMs() { // fine-grained monotonic time
    using namespace std::chrono;
    return duration<double, std::milli>(steady_clock::now().time_since_epoch()).count();
}

std::string fmt(double v, int digits = 1) {
    char buf[32];
    std::snprintf(buf, sizeof buf, "%.*f", digits, v);
    return buf;
}

double percentile(const std::vector<double>& sorted, double p) {
    return sorted.empty() ? 0 : sorted[std::min(sorted.size() - 1, static_cast<size_t>(p * static_cast<double>(sorted.size())))];
}

// stats of a node: id, keys, entries, digest (empty if unreachable)
rpc::Strings stats(const std::string& node) {
    const rpc::Reply r = rpc::Client(node, 1000).call("stats");
    return r.ok && r.values.size() == 4 ? r.values : rpc::Strings{};
}

// Do all nodes report the same digest (= hold the same data)?
bool converged(const std::vector<std::string>& nodes) {
    std::set<std::string> digests;
    for (const std::string& n : nodes) {
        const rpc::Strings s = stats(n);
        if (s.empty()) return false;
        digests.insert(s[3]);
    }
    return digests.size() == 1;
}

// ms until all nodes converged; -1 on timeout
double waitConverged(const std::vector<std::string>& nodes, double timeoutMs = 60000) {
    const double start = nowMs();
    for (; nowMs() - start < timeoutMs; sleepMs(10)) {
        if (converged(nodes)) return nowMs() - start;
    }
    return -1;
}

// --- commands -------------------------------------------------------------------

// Writes key:0 .. key:N-1 through the load balancer.
int fill(const Args& a) {
    const double start = nowMs();
    std::atomic<long long> errors{0};
    runThreads(a.clients, [&](long long c) {
        rpc::Client lb(a.lb);
        for (long long i = c; i < a.keys; i += a.clients) errors += !lb.call("put", {"key:" + std::to_string(i), "v" + std::to_string(i)}).ok;
    });
    std::printf("fill: %lld keys in %.0f ms, %lld errors\n", a.keys, nowMs() - start, errors.load());
    return errors ? 1 : 0;
}

// Clients read and write random keys through the LB for a while.
int load(const Args& a) {
    std::vector<std::vector<double>> latencies(static_cast<size_t>(a.clients));
    std::atomic<long long> errors{0};
    const double end = nowMs() + a.seconds * 1000;
    runThreads(a.clients, [&](long long c) {
        rpc::Client lb(a.lb);
        std::mt19937_64 rnd(static_cast<uint64_t>(c));
        std::uniform_real_distribution<double> coin(0, 1);
        for (double t0 = nowMs(); t0 < end; t0 = nowMs()) {
            const std::string key = "key:" + std::to_string(rnd() % static_cast<uint64_t>(a.keys));
            const rpc::Reply r = coin(rnd) < a.reads ? lb.call("get", {key}) : lb.call("put", {key, std::string(16, 'x')});
            if (r.ok) latencies[static_cast<size_t>(c)].push_back(nowMs() - t0);
            else ++errors;
        }
    });
    std::vector<double> all;
    for (const auto& v : latencies) all.insert(all.end(), v.begin(), v.end());
    std::sort(all.begin(), all.end());
    const double ops = static_cast<double>(all.size()) / a.seconds, p50 = percentile(all, 0.5), p99 = percentile(all, 0.99);
    std::printf("load: %lld clients, %.0f ops/s, p50 %.3f ms, p99 %.3f ms, %lld errors\n", a.clients, ops, p50, p99, errors.load());
    writeRows(a, "label,clients,ops_per_s,p50_ms,p99_ms,errors",
              {std::to_string(a.clients) + "," + fmt(ops, 0) + "," + fmt(p50, 3) + "," + fmt(p99, 3) + "," + std::to_string(errors.load())});
    return 0;
}

// Write a new value, wait `delay` ms, read it back through the LB. The read
// goes to another node (round-robin), so it is stale until the update has
// spread there.
int stale(const Args& a) {
    rpc::Client lb(a.lb);
    std::vector<std::string> rows;
    for (const std::string& d : split(a.delays, ',')) {
        long long delay = 0, old = 0;
        parseInt(d, delay);
        for (long long i = 0; i < a.samples; ++i) {
            const std::string key = "stale:" + std::to_string(i % 100), value = d + ":" + std::to_string(i) + ":" + std::to_string(wallMs());
            const rpc::Reply put = lb.call("put", {key, value});
            sleepMs(delay);
            const rpc::Reply r = lb.call("get", {key});
            if (!put.ok || !r.ok) { // a failed call is not a stale read: stop, the numbers would be wrong
                std::fprintf(stderr, "stale: request failed: %s\n", (put.ok ? r : put).error.c_str());
                return 1;
            }
            old += r.values[1] != value;
        }
        const double pct = 100.0 * static_cast<double>(old) / static_cast<double>(a.samples);
        rows.push_back(d + "," + std::to_string(a.samples) + "," + std::to_string(old) + "," + fmt(pct));
        std::printf("stale: delay %4lld ms -> %5.1f%% stale reads\n", delay, pct);
    }
    writeRows(a, "label,delay_ms,reads,stale,stale_pct", rows);
    return 0;
}

// Writes a key on one node and polls every node until all have it: when
// did the 1st, 2nd, ... other node see it?
int propagation(const Args& a) {
    std::vector<rpc::Client> clients;
    for (const std::string& n : a.nodes) clients.emplace_back(n);
    std::vector<std::string> rows;
    std::vector<double> last;
    for (long long k = 0; k < a.keys; ++k) {
        const size_t writer = static_cast<size_t>(k) % clients.size();
        const std::string key = "prop:" + std::to_string(wallMs()) + ":" + std::to_string(k);
        const double start = nowMs();
        const rpc::Reply put = clients[writer].call("put", {key, "v"});
        if (!put.ok) {
            std::fprintf(stderr, "propagation: put failed: %s\n", put.error.c_str());
            return 1;
        }
        std::vector<double> seen;
        std::vector<bool> has(clients.size(), false);
        has[writer] = true;
        while (seen.size() + 1 < clients.size() && nowMs() - start < 30000) {
            for (size_t i = 0; i < clients.size(); ++i) {
                if (has[i]) continue;
                const rpc::Reply r = clients[i].call("get", {key});
                if (r.ok && r.values[0] == "1") {
                    has[i] = true;
                    seen.push_back(nowMs() - start);
                }
            }
        }
        std::sort(seen.begin(), seen.end());
        for (size_t rank = 0; rank < seen.size(); ++rank) rows.push_back(std::to_string(k) + "," + std::to_string(rank + 1) + "," + fmt(seen[rank]));
        if (seen.size() + 1 == clients.size()) last.push_back(seen.back());
    }
    writeRows(a, "label,key,rank,ms", rows);
    std::sort(last.begin(), last.end());
    std::printf("propagation: all %zu nodes after median %.0f ms, p95 %.0f ms (%lld keys)\n", a.nodes.size(), percentile(last, 0.5),
                percentile(last, 0.95), a.keys);
    return 0;
}

// After node X restarted empty: its key count over time, until all nodes
// hold the same data again.
int recovery(const Args& a) {
    std::vector<std::string> rows;
    const double start = nowMs();
    long long keys = 0;
    bool done = false;
    double t = 0;
    while (!done && (t = nowMs() - start) < 60000) {
        done = converged(a.nodes); // first: the key count read after it is then final
        const rpc::Strings s = stats(a.node);
        keys = 0;
        if (!s.empty()) parseInt(s[1], keys);
        rows.push_back(fmt(t, 0) + "," + std::to_string(keys));
        if (!done) sleepMs(20);
    }
    writeRows(a, "label,t_ms,keys", rows);
    std::printf("recovery: %s has %lld keys, %s after %.0f ms\n", a.node.c_str(), keys, done ? "converged" : "NOT converged", t);
    return done ? 0 : 1;
}

// Every node gets writes to the same keys at the same time, each with its
// own value; then: how long until all nodes agree, and on one value per key?
int conflict(const Args& a) {
    std::atomic<size_t> ready{0};
    std::atomic<long long> errors{0};
    runThreads(static_cast<long long>(a.nodes.size()), [&](long long i) {
        rpc::Client node(a.nodes[static_cast<size_t>(i)]);
        node.call("ping"); // connect first, then start together
        ++ready;
        while (ready < a.nodes.size()) std::this_thread::yield();
        for (long long k = 0; k < a.keys; ++k) errors += !node.call("put", {"conflict:" + std::to_string(k), "from-" + std::to_string(i)}).ok;
    });
    if (errors) {
        std::fprintf(stderr, "conflict: %lld writes failed\n", errors.load());
        return 1;
    }
    const double ms = waitConverged(a.nodes);
    long long differ = 0;
    std::vector<rpc::Client> clients;
    for (const std::string& n : a.nodes) clients.emplace_back(n);
    for (long long k = 0; k < a.keys; k += 10) {
        std::set<std::string> values;
        for (rpc::Client& c : clients) {
            const rpc::Reply r = c.call("get", {"conflict:" + std::to_string(k)});
            values.insert(r.ok ? r.values[1] : "?");
        }
        differ += values.size() > 1;
    }
    std::printf("conflict: converged after %.0f ms, %lld sampled keys still differ\n", ms, differ);
    writeRows(a, "label,keys,converge_ms,keys_differing", {std::to_string(a.keys) + "," + fmt(ms, 0) + "," + std::to_string(differ)});
    return 0;
}

} // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        std::fprintf(stderr, "usage: kvbench fill|load|stale|propagation|recovery|conflict [options], see the top of kvbench.cpp\n");
        return 2;
    }
    const Options o(argc, argv, 2);
    Args a;
    a.lb = o.text("--lb", "127.0.0.1:8000");
    a.nodes = split(o.text("--nodes"), ',');
    a.node = o.text("--node");
    a.label = o.text("--label");
    a.out = o.text("--out");
    a.delays = o.text("--delays", "0,10,20,50,100,200,500");
    a.keys = std::max(1LL, o.number("--keys", 1000));
    a.clients = std::max(1LL, o.number("--clients", 4));
    a.samples = std::max(1LL, o.number("--samples", 200));
    a.seconds = std::stod(o.text("--seconds", "5"));
    a.reads = std::stod(o.text("--reads", "0.5"));
    const std::string cmd = argv[1];
    if (cmd == "fill") return fill(a);
    if (cmd == "load") return load(a);
    if (cmd == "stale") return stale(a);
    if ((cmd == "propagation" || cmd == "conflict" || cmd == "recovery") && a.nodes.size() < 2) {
        std::fprintf(stderr, "%s needs --nodes A,B,...\n", cmd.c_str());
        return 2;
    }
    if (cmd == "propagation") return propagation(a);
    if (cmd == "recovery") return recovery(a);
    if (cmd == "conflict") return conflict(a);
    std::fprintf(stderr, "unknown command %s\n", cmd.c_str());
    return 2;
}
