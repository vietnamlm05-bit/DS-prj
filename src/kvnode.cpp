// kvnode: one data node.
//
//   kvnode --id n1 --port 8001 --peers 127.0.0.1:8002,127.0.0.1:8003,...
//          [--host 127.0.0.1] [--fanout 2] [--rounds 3] [--gossip-ms 100] [--sync-ms 1000]
#include <cstdio>

#include "node.h"
#include "options.h"

int main(int argc, char** argv) {
    kv::blockStopSignals();
    const kv::Options o(argc, argv, 1);
    kv::NodeConfig c;
    c.id = o.text("--id", "n1");
    c.host = o.text("--host", "127.0.0.1");
    c.port = static_cast<uint16_t>(o.number("--port", 8001));
    c.fanout = static_cast<int>(o.number("--fanout", 2));
    c.rounds = static_cast<int>(o.number("--rounds", 3));
    c.gossipMs = static_cast<int>(o.number("--gossip-ms", 100));
    c.syncMs = static_cast<int>(o.number("--sync-ms", 1000));
    const std::string self = c.host + ":" + std::to_string(c.port);
    for (const std::string& p : kv::split(o.text("--peers"), ',')) {
        if (p != self) c.peers.push_back(p); // the list may contain this node too
    }
    if (!o.positional().empty()) {
        std::fprintf(stderr, "usage: kvnode --id ID --port PORT --peers HOST:PORT,... [--host H] [--fanout N]\n"
                             "              [--rounds N] [--gossip-ms MS] [--sync-ms MS]\n");
        return 2;
    }
    // Two nodes with the same id break last-writer-wins: writes with the same
    // (ts, id) never converge. Refuse to start if a running peer has our id.
    for (const std::string& p : c.peers) {
        const kv::rpc::Reply r = kv::rpc::Client(p, 300).call("ping");
        if (r.ok && !r.values.empty() && r.values[0] == c.id) {
            std::fprintf(stderr, "kvnode: id %s is already used by %s: give every node its own --id\n",
                         c.id.c_str(), p.c_str());
            return 1;
        }
    }
    kv::Node node(c);
    std::string error;
    if (!node.listen(error)) {
        std::fprintf(stderr, "kvnode: %s\n", error.c_str());
        return 1;
    }
    node.start();
    std::fprintf(stderr, "node %s on %s, %zu peers\n", c.id.c_str(), self.c_str(), c.peers.size());
    kv::waitForStopSignal();
    node.stop();
    return 0;
}
