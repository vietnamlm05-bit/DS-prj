#pragma once
// The load balancer: the one address clients use.
//
// It offers the client API of a node (get, put, delete) and forwards each
// call to the next node in round-robin order, so consecutive requests land
// on different nodes. A node whose call fails is marked down and the
// request goes to the next one. A health check pings every node every
// checkMs and brings recovered nodes back. Extra method: nodes, which
// returns address and up (1/0) of every node.

#include <condition_variable>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "rpc.h"

namespace kv {

class LoadBalancer {
public:
    LoadBalancer(std::vector<std::string> nodes, int checkMs = 500, int timeoutMs = 1000)
        : nodes_(std::move(nodes)), up_(nodes_.size(), true), checkMs_(checkMs), timeoutMs_(timeoutMs) {}
    ~LoadBalancer() { stop(); }

    bool listen(const std::string& host, uint16_t port, std::string& error) { return server_.listen(host, port, error); }
    void start();
    void stop();
    uint16_t port() const { return server_.port(); }

private:
    rpc::Reply handle(const std::string& method, const rpc::Strings& args);
    rpc::Reply forward(const std::string& method, const rpc::Strings& args);
    void mark(size_t node, bool up);
    void healthLoop();

    std::vector<std::string> nodes_;
    rpc::Server server_;
    std::mutex mutex_; // guards up_, next_, stopping_
    std::vector<bool> up_;
    size_t next_ = 0;
    bool stopping_ = false;
    std::condition_variable wake_;
    std::thread health_;
    int checkMs_, timeoutMs_;
};

} // namespace kv
