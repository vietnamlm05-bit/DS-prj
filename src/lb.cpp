#include "lb.h"

#include <cstdio>
#include <map>

namespace kv {

void LoadBalancer::start() {
    server_.start([this](const std::string& method, const rpc::Strings& args) { return handle(method, args); });
    health_ = std::thread([this] { healthLoop(); });
}

void LoadBalancer::stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    wake_.notify_all();
    if (health_.joinable()) health_.join();
    server_.stop();
}

void LoadBalancer::mark(size_t node, bool up) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (up_[node] != up) std::fprintf(stderr, "lb: node %s is %s\n", nodes_[node].c_str(), up ? "up" : "DOWN");
    up_[node] = up;
}

rpc::Reply LoadBalancer::handle(const std::string& method, const rpc::Strings& args) {
    if (method == "get" || method == "put" || method == "delete") return forward(method, args);
    if (method == "nodes") {
        std::lock_guard<std::mutex> lock(mutex_);
        rpc::Strings out;
        for (size_t i = 0; i < nodes_.size(); ++i) out.insert(out.end(), {nodes_[i], up_[i] ? "1" : "0"});
        return rpc::Reply::success(out);
    }
    return rpc::Reply::failure("unknown method: " + method);
}

rpc::Reply LoadBalancer::forward(const std::string& method, const rpc::Strings& args) {
    // The nodes to try, round-robin from the next one: healthy ones first,
    // the ones marked down last (they may be back before the health check knows).
    std::vector<size_t> order;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const size_t start = next_++ % nodes_.size();
        for (int pass = 0; pass < 2; ++pass) {
            for (size_t i = 0; i < nodes_.size(); ++i) {
                const size_t n = (start + i) % nodes_.size();
                if (up_[n] == (pass == 0)) order.push_back(n);
            }
        }
    }
    // Connections to the nodes, one set per LB thread (rpc::Client is not
    // thread-safe), keyed by this LB and the node address.
    thread_local std::map<std::pair<const LoadBalancer*, std::string>, rpc::Client> clients;
    for (size_t n : order) {
        auto it = clients.find({this, nodes_[n]});
        if (it == clients.end()) it = clients.emplace(std::make_pair(this, nodes_[n]), rpc::Client(nodes_[n], timeoutMs_)).first;
        rpc::Reply reply = it->second.call(method, args);
        if (!reply.ioError) return reply; // an answer, even an error answer, ends the search
        mark(n, false);
    }
    return rpc::Reply::failure("no data node is reachable");
}

void LoadBalancer::healthLoop() {
    std::vector<rpc::Client> clients;
    for (const std::string& n : nodes_) clients.emplace_back(n, timeoutMs_);
    std::unique_lock<std::mutex> lock(mutex_);
    while (!wake_.wait_for(lock, std::chrono::milliseconds(checkMs_), [this] { return stopping_; })) {
        lock.unlock();
        for (size_t i = 0; i < clients.size(); ++i) mark(i, clients[i].call("ping").ok);
        lock.lock();
    }
}

} // namespace kv
