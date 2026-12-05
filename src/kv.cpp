// kv: command-line client.
//
//   kv put KEY VALUE      write (through the load balancer)
//   kv get KEY            read
//   kv del KEY            delete
//   kv status             every node: up/down, keys, digest; converged or not
//
// --lb HOST:PORT picks the load balancer (default 127.0.0.1:8000);
// --node HOST:PORT talks to one node directly (to watch the propagation).
// get / put / del print which node served the request.
#include <cstdio>
#include <set>

#include "options.h"
#include "rpc.h"

using namespace kv;

namespace {

int usage() {
    std::fprintf(stderr, "usage: kv [--lb HOST:PORT | --node HOST:PORT] put KEY VALUE | get KEY | del KEY | status\n");
    return 2;
}

int fail(const rpc::Reply& r) {
    std::fprintf(stderr, "error: %s\n", r.error.c_str());
    return 1;
}

int status(const std::string& lb) {
    const rpc::Reply nodes = rpc::Client(lb).call("nodes");
    if (!nodes.ok) return fail(nodes);
    std::set<std::string> digests;
    std::printf("%-22s%-7s%-6s%8s  %s\n", "node", "state", "id", "keys", "digest");
    for (size_t i = 0; i + 1 < nodes.values.size(); i += 2) {
        const std::string& addr = nodes.values[i];
        const rpc::Reply s = rpc::Client(addr, 1000).call("stats"); // id, keys, entries, digest
        if (!s.ok || s.values.size() < 4) {
            std::printf("%-22s%-7s\n", addr.c_str(), "DOWN");
            continue;
        }
        digests.insert(s.values[3]);
        std::printf("%-22s%-7s%-6s%8s  %s\n", addr.c_str(), nodes.values[i + 1] == "1" ? "up" : "down?", s.values[0].c_str(),
                    s.values[1].c_str(), s.values[3].c_str());
    }
    if (digests.size() == 1) std::printf("all reachable nodes have the same data\n");
    else std::printf("not converged yet: %zu different digests\n", digests.size());
    return 0;
}

} // namespace

int main(int argc, char** argv) {
    const Options o(argc, argv, 1);
    const std::vector<std::string>& args = o.positional();
    const std::string lb = o.text("--lb", "127.0.0.1:8000"), target = o.text("--node", lb);
    if (args.empty()) return usage();
    const std::string& cmd = args[0];
    if (cmd == "status" && args.size() == 1) return status(lb);
    rpc::Client client(target);
    if (cmd == "put" && args.size() == 3) {
        const rpc::Reply r = client.call("put", {args[1], args[2]});
        if (!r.ok) return fail(r);
        std::printf("OK (node %s)\n", r.values[0].c_str());
    } else if (cmd == "del" && args.size() == 2) {
        const rpc::Reply r = client.call("delete", {args[1]});
        if (!r.ok) return fail(r);
        std::printf("OK (node %s)\n", r.values[0].c_str());
    } else if (cmd == "get" && args.size() == 2) {
        const rpc::Reply r = client.call("get", {args[1]}); // found, value, node
        if (!r.ok) return fail(r);
        std::printf("%s   (node %s)\n", r.values[0] == "1" ? r.values[1].c_str() : "(nil)", r.values[2].c_str());
    } else {
        return usage();
    }
    return 0;
}
