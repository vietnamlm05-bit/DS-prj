// kv: the client. One-shot commands or an interactive prompt.
//
//   kv put KEY VALUE      write (through the load balancer)
//   kv get KEY            read
//   kv del KEY            delete
//   kv status             every node: up/down, keys, digest; converged or not
//   kv                    no command: interactive prompt ("> "), type "help"
//
// --lb HOST:PORT picks the load balancer (default 127.0.0.1:8000);
// --port P is short for --lb 127.0.0.1:P;
// --node HOST:PORT talks to one node directly (to watch the propagation).
// get / put / del print which node served the request.
#include <unistd.h>

#include <cstdio>
#include <iostream>
#include <map>
#include <set>
#include <sstream>

#include "options.h"
#include "rpc.h"

using namespace kv;

namespace {

// Shown by "help" and when the prompt starts.
const char* const kHelp =
    "commands:\n"
    "  put KEY VALUE    write KEY (the value is the rest of the line)\n"
    "  get KEY          read KEY; prints the value and the node that served it\n"
    "  del KEY          delete KEY\n"
    "  status           every node: up/down, number of keys, digest\n"
    "  help             this list\n"
    "  quit             leave (also exit, or Ctrl-D)\n";

int fail(const rpc::Reply& r) {
    std::fprintf(stderr, "error: %s\n", r.error.c_str());
    return 1;
}

// The client API, shared by both modes. `target` is the LB or one node:
// both answer get / put / delete the same way.

int put(rpc::Client& target, const std::string& key, const std::string& value) {
    const rpc::Reply r = target.call("put", {key, value}); // -> [node id]
    if (!r.ok) return fail(r);
    std::printf("OK (node %s)\n", r.values[0].c_str());
    return 0;
}

int del(rpc::Client& target, const std::string& key) {
    const rpc::Reply r = target.call("delete", {key}); // -> [node id]
    if (!r.ok) return fail(r);
    std::printf("OK (node %s)\n", r.values[0].c_str());
    return 0;
}

int get(rpc::Client& target, const std::string& key) {
    const rpc::Reply r = target.call("get", {key}); // -> [found 1/0, value, node id]
    if (!r.ok) return fail(r);
    std::printf("%s   (node %s)\n", r.values[0] == "1" ? r.values[1].c_str() : "(nil)", r.values[2].c_str());
    return 0;
}

int status(const std::string& lb) {
    const rpc::Reply reply = rpc::Client(lb).call("nodes"); // [addr, up 1/0, addr, up 1/0, ...]
    if (!reply.ok) return fail(reply);
    const rpc::Strings& nodes = reply.values;
    std::set<std::string> digests;
    std::map<std::string, std::vector<std::string>> byId; // id -> addresses that answered with it
    std::printf("%-22s%-7s%-6s%8s  %s\n", "node", "state", "id", "keys", "digest");
    for (size_t i = 0; i + 1 < nodes.size(); i += 2) {
        const std::string& addr = nodes[i];
        const rpc::Reply s = rpc::Client(addr, 1000).call("stats"); // id, keys, entries, digest
        if (!s.ok || s.values.size() < 4) {
            std::printf("%-22s%-7s\n", addr.c_str(), "DOWN");
            continue;
        }
        digests.insert(s.values[3]);
        byId[s.values[0]].push_back(addr);
        std::printf("%-22s%-7s%-6s%8s  %s\n", addr.c_str(), nodes[i + 1] == "1" ? "up" : "down?", s.values[0].c_str(),
                    s.values[1].c_str(), s.values[3].c_str());
    }
    if (digests.size() == 1) std::printf("all reachable nodes have the same data\n");
    else std::printf("not converged yet: %zu different digests\n", digests.size());
    int result = 0;
    for (const auto& [id, addrs] : byId) {
        if (addrs.size() < 2) continue;
        std::string list;
        for (const std::string& a : addrs) list += (list.empty() ? "" : ", ") + a;
        std::printf("ERROR: id %s is used by %zu nodes (%s): give every node its own --id\n", id.c_str(),
                    addrs.size(), list.c_str());
        result = 1;
    }
    return result;
}

// Interactive mode: reads one command per line until quit or end of input.
// The same commands as the one-shot mode, sent to `target` (the LB, or
// the node given with --node). The prompt "> " is only printed when stdin is a terminal, so piped input
// (printf 'put a 1\nget a\n' | kv) gives clean output.
int repl(const std::string& lb, const std::string& target) {
    const bool tty = isatty(STDIN_FILENO);
    rpc::Client client(target); // reused for every command: one connection
    if (tty) std::printf("gossipkv client, connected to %s\n%s\n", target.c_str(), kHelp);
    std::string line;
    while (true) {
        if (tty) {
            std::printf("> ");
            std::fflush(stdout);
        }
        if (!std::getline(std::cin, line)) break; // Ctrl-D / end of input
        std::istringstream in(line);
        std::string cmd, key;
        in >> cmd >> key;
        if (cmd.empty()) continue;
        if (cmd == "quit" || cmd == "exit") break;
        if (cmd == "help") {
            std::printf("%s", kHelp);
        } else if (cmd == "put" && !key.empty()) {
            std::string value;
            std::getline(in >> std::ws, value); // the rest of the line, spaces included
            if (value.empty()) std::printf("usage: put KEY VALUE\n");
            else put(client, key, value);
        } else if (cmd == "get" && !key.empty()) {
            get(client, key);
        } else if (cmd == "del" && !key.empty()) {
            del(client, key);
        } else if (cmd == "status") {
            status(lb);
        } else {
            std::printf("unknown command or missing argument; type help\n");
        }
    }
    return 0;
}

} // namespace

int main(int argc, char** argv) {
    const Options o(argc, argv, 1);
    const std::vector<std::string>& args = o.positional();
    const std::string port = o.text("--port");
    const std::string lb = o.text("--lb", port.empty() ? "127.0.0.1:8000" : "127.0.0.1:" + port);
    const std::string target = o.text("--node", lb);
    if (args.empty()) return repl(lb, target); // no command: interactive prompt

    // One-shot mode: one command from the arguments, exit code 0 = success.
    const std::string& cmd = args[0];
    rpc::Client client(target);
    if (cmd == "put" && args.size() == 3) return put(client, args[1], args[2]);
    if (cmd == "get" && args.size() == 2) return get(client, args[1]);
    if (cmd == "del" && args.size() == 2) return del(client, args[1]);
    if (cmd == "status" && args.size() == 1) return status(lb);
    std::fprintf(stderr, "usage: kv [--lb HOST:PORT | --port P] [--node HOST:PORT] [put KEY VALUE | get KEY | del KEY | status]\n"
                         "       no command: interactive prompt\n%s", kHelp);
    return 2;
}
