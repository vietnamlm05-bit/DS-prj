#include "common.h"

#include <signal.h>

#include <chrono>
#include <thread>

#include "options.h"

namespace kv {

int64_t wallMs() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

int64_t steadyMs() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}

void sleepMs(int64_t ms) { std::this_thread::sleep_for(std::chrono::milliseconds(ms)); }

uint64_t fnv1a(std::string_view data) {
    uint64_t h = 0xcbf29ce484222325ULL;
    for (unsigned char c : data) h = (h ^ c) * 0x100000001b3ULL;
    return h;
}

std::string hex64(uint64_t v) {
    static const char* digits = "0123456789abcdef";
    std::string out(16, '0');
    for (int i = 15; i >= 0; --i, v >>= 4) out[static_cast<size_t>(i)] = digits[v & 15];
    return out;
}

uint64_t Entry::fingerprint(const std::string& key) const {
    std::string text = key + '\0' + std::to_string(ts) + '\0' + origin + '\0';
    text += deleted ? std::string("\x01") : '\0' + value;
    return fnv1a(text);
}

void appendEntry(std::vector<std::string>& out, const std::string& key, const Entry& e) {
    out.insert(out.end(), {key, e.value, e.deleted ? "1" : "0", std::to_string(e.ts), e.origin});
}

bool readEntry(const std::vector<std::string>& in, size_t at, std::string& key, Entry& e) {
    long long ts = 0;
    if (at + kEntryFields > in.size() || !parseInt(in[at + 3], ts) || ts < 0) return false;
    key = in[at];
    e.value = in[at + 1];
    e.deleted = in[at + 2] == "1";
    e.ts = static_cast<uint64_t>(ts);
    e.origin = in[at + 4];
    return true;
}

bool parseInt(std::string_view s, long long& v) {
    if (s.empty() || s.size() > 19) return false;
    long long r = 0;
    size_t i = s[0] == '-' ? 1 : 0;
    if (i == s.size()) return false;
    for (; i < s.size(); ++i) {
        if (s[i] < '0' || s[i] > '9') return false;
        r = r * 10 + (s[i] - '0');
    }
    v = s[0] == '-' ? -r : r;
    return true;
}

std::vector<std::string> split(std::string_view s, char sep) {
    std::vector<std::string> parts;
    size_t start = 0;
    while (start <= s.size()) {
        const size_t end = std::min(s.find(sep, start), s.size());
        if (end > start) parts.emplace_back(s.substr(start, end - start));
        start = end + 1;
    }
    return parts;
}

namespace {
sigset_t stopSignals() {
    sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGINT);
    sigaddset(&set, SIGTERM);
    return set;
}
} // namespace

void blockStopSignals() {
    const sigset_t set = stopSignals();
    pthread_sigmask(SIG_BLOCK, &set, nullptr);
}

void waitForStopSignal() {
    const sigset_t set = stopSignals();
    int signal = 0;
    sigwait(&set, &signal);
}

} // namespace kv
