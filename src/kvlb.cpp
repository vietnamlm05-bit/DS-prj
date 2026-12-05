// kvlb: the load balancer.
//
//   kvlb --port 8000 --nodes 127.0.0.1:8001,...,127.0.0.1:8005 [--host 127.0.0.1] [--check-ms 500]
#include <cstdio>

#include "lb.h"
#include "options.h"

int main(int argc, char** argv) {
    kv::blockStopSignals();
    const kv::Options o(argc, argv, 1);
    const std::vector<std::string> nodes = kv::split(o.text("--nodes"), ',');
    if (nodes.empty() || !o.positional().empty()) {
        std::fprintf(stderr, "usage: kvlb --nodes HOST:PORT,... [--port 8000] [--host H] [--check-ms MS]\n");
        return 2;
    }
    const std::string host = o.text("--host", "127.0.0.1");
    const auto port = static_cast<uint16_t>(o.number("--port", 8000));
    kv::LoadBalancer lb(nodes, static_cast<int>(o.number("--check-ms", 500)));
    std::string error;
    if (!lb.listen(host, port, error)) {
        std::fprintf(stderr, "kvlb: %s\n", error.c_str());
        return 1;
    }
    lb.start();
    std::fprintf(stderr, "lb on %s:%u, %zu nodes\n", host.c_str(), port, nodes.size());
    kv::waitForStopSignal();
    lb.stop();
    return 0;
}
