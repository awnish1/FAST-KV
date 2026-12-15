#include "internal.hpp"

#include <cstring>
#include <netinet/tcp.h>

namespace fastkv::cluster {
using namespace std::chrono_literals;

namespace {
// Each lane has one outstanding RPC. Mutations use lane zero; read batches
// use additional lanes without starting manager threads.
struct NodeConnection {
    FD socket;
    int timeoutMs = 0;
    explicit NodeConnection(int fd) : socket(fd) {}
};
using ConnectionKey = std::pair<int, unsigned>;
std::map<ConnectionKey, std::unique_ptr<NodeConnection>> connections;

void invalidate(int port) {
    auto it = connections.lower_bound({port, 0});
    while (it != connections.end() && it->first.first == port) it = connections.erase(it);
}

std::runtime_error socketError(int port, const char* stage, int error) {
    return std::runtime_error("node " + std::to_string(port) + " " + stage +
        ": errno=" + std::to_string(error) + " (" + std::strerror(error) + ")");
}

void setTimeout(NodeConnection& connection, int port, int milliseconds) {
    if (connection.timeoutMs == milliseconds) return;
    timeval limit{milliseconds / 1000, (milliseconds % 1000) * 1000};
    int fd = connection.socket.value;
    if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof(limit)) ||
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &limit, sizeof(limit)))
        throw socketError(port, "timeout configuration failed", errno);
    connection.timeoutMs = milliseconds;
}

NodeConnection& acquire(int port, int timeoutMs, unsigned lane = 0) {
    auto found = connections.find({port, lane});
    if (found != connections.end()) {
        setTimeout(*found->second, port, timeoutMs);
        return *found->second;
    }
    auto connection = std::make_unique<NodeConnection>(socket(AF_INET, SOCK_STREAM, 0));
    int fd = connection->socket.value;
    if (fd < 0) throw socketError(port, "socket creation failed", errno);
    int one = 1;
    // Storage processes must not inherit manager RPC sockets through exec.
    if (fcntl(fd, F_SETFD, FD_CLOEXEC) < 0 ||
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one)))
        throw socketError(port, "socket configuration failed", errno);
    setTimeout(*connection, port, timeoutMs);
    auto address = addressFor(port);
    if (connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)))
        throw socketError(port, "connect failed", errno);
    return *connections.emplace(ConnectionKey{port, lane}, std::move(connection)).first->second;
}

std::string exchange(int port, std::string request, int timeoutMs, std::size_t replyLimit) {
    try {
        int fd = acquire(port, timeoutMs).socket.value;
        request += '\n';
        std::size_t offset = 0;
        while (offset < request.size()) {
            auto n = send(fd, request.data() + offset, request.size() - offset, 0);
            if (n < 0 && errno == EINTR) continue;
            if (n < 0) throw socketError(port, "send failed; outcome unknown", errno);
            if (n == 0) throw std::runtime_error("node send closed; outcome unknown");
            offset += static_cast<std::size_t>(n);
        }
        std::string reply;
        char buf[8192];
        for (;;) {
            auto n = recv(fd, buf, sizeof(buf), 0);
            if (n < 0 && errno == EINTR) continue;
            if (n < 0) throw socketError(port, "receive failed; outcome unknown", errno);
            if (n == 0) throw std::runtime_error("node " + std::to_string(port) +
                                                " reply closed; outcome unknown");
            std::string_view chunk(buf, static_cast<std::size_t>(n));
            auto end = chunk.find('\n');
            auto length = end == chunk.npos ? chunk.size() : end;
            if (length > replyLimit - reply.size())
                throw std::runtime_error("node reply too large; outcome unknown");
            reply.append(chunk.data(), length);
            if (end != chunk.npos) {
                if (end + 1 != chunk.size())
                    throw std::runtime_error("unexpected trailing node response; outcome unknown");
                return reply;
            }
        }
    } catch (...) {
        // A partial send/reply cannot be safely resumed on a new connection.
        // Discard the stream; the next independent request reconnects.
        invalidate(port);
        throw;
    }
}
} // namespace

std::optional<Stats> parseStats(std::string_view line) {
    if (line.size() > 256) return {};
    if (!line.starts_with("used_bytes=")) return {};
    line.remove_prefix(11);
    auto sep = line.find(" max_bytes=");
    Stats s{};
    if (sep == line.npos || !parseNumber(line.substr(0, sep), s.used)) return {};
    line.remove_prefix(sep + 11);
    sep = line.find(" keys=");
    if (sep == line.npos || !parseNumber(line.substr(0, sep), s.max) || s.max == 0) return {};
    return s;
}

std::optional<Stats> stats(int port) {
    try { return parseStats(exchange(port, "STATS", 500, 256)); }
    catch (const std::runtime_error&) { return {}; }
}

bool Node::alive() {
    if (pid < 0) return false;
    int status;
    pid_t r;
    do { r = waitpid(pid, &status, WNOHANG); } while (r < 0 && errno == EINTR);
    if (r == 0) return true;
    invalidate(port);
    pid = -1;
    return false;
}

void Node::terminate() {
    invalidate(port);
    if (!alive()) return;
    kill(pid, SIGTERM);
    for (int i = 0; i < 100 && alive(); ++i) std::this_thread::sleep_for(20ms);
    if (pid > 0) {
        kill(pid, SIGKILL);
        while (waitpid(pid, nullptr, 0) < 0 && errno == EINTR) {}
        pid = -1;
    }
}

Node::~Node() { terminate(); }

void start(Node& node, const fs::path& binary, const fs::path& dir, Bytes capacity) {
    invalidate(node.port);
    node.nextHealthCheck = {};
    auto address = addressFor(node.port);
    {
        FD check(socket(AF_INET, SOCK_STREAM, 0));
        if (check.value < 0) throw std::runtime_error("Cannot create probe socket");
        if (connect(check.value, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0)
            throw std::runtime_error("Port " + std::to_string(node.port) + " already has a listener");
        if (errno != ECONNREFUSED) throw std::runtime_error("Cannot check node port");
    }
    fs::create_directories(dir);
#if defined(__linux__)
    prepareCgroup(node.port);
#endif
    std::string port = std::to_string(node.port);
    std::string bytes = std::to_string(capacity);
    node.pid = fork();
    if (node.pid < 0) throw std::runtime_error("fork failed");
    if (node.pid == 0) {
        applyChildOSControls(node.port);
        if (chdir(dir.c_str()) < 0) { std::perror("chdir"); _exit(1); }
        execl(binary.c_str(), "fast-kv", port.c_str(), bytes.c_str(), static_cast<char*>(nullptr));
        std::perror("exec fast-kv");
        _exit(1);
    }
    for (int i = 0; i < 100 && !stopping; ++i) {
        if (!node.alive()) throw std::runtime_error("Node exited during startup on port " + port);
        auto s = stats(node.port);
        if (s && s->max == capacity) {
            node.startedAt = std::chrono::steady_clock::now();
            std::cout << "READY port=" << port << " pid=" << node.pid << std::endl;
            return;
        }
        std::this_thread::sleep_for(50ms);
    }
    if (!stopping) throw std::runtime_error("Node did not report the expected STATS on port " + port);
}

fs::path nodeDir(int port) {
    if (port >= firstPort && port < firstPort + static_cast<int>(maxLocalNodes))
        return fs::path("cluster-data") / ("node-" + std::to_string(port - firstPort + 1));
    if (port >= firstReplicaPort && port < firstReplicaPort + static_cast<int>(maxLocalNodes))
        return fs::path("cluster-data") / ("replica-" + std::to_string(port - firstReplicaPort + 1));
    throw std::runtime_error("invalid storage port");
}

fs::path activeFile(unsigned slot) {
    return fs::path("cluster-data") / ("shard-" + std::to_string(slot + 1) + ".active");
}

void saveActivePort(unsigned slot, int port) {
    auto file = activeFile(slot);
    auto tmp = file.string() + ".tmp";
    std::ofstream out(tmp, std::ios::trunc);
    out << port << '\n';
    out.close();
    if (!out) throw std::runtime_error("could not persist promotion");
    fs::rename(tmp, file);
}

int loadActivePort(unsigned slot) {
    int defaultPort = firstPort + static_cast<int>(slot);
    std::ifstream in(activeFile(slot));
    if (!in) return defaultPort;
    int port = 0;
    std::string extra;
    if (!(in >> port) || (in >> extra) ||
        (port != defaultPort && port != firstReplicaPort + static_cast<int>(slot)))
        throw std::runtime_error("invalid active-shard marker");
    return port;
}

void saveCapacity(const fs::path& file, Bytes bytes) {
    auto temp = file.string() + ".tmp";
    std::ofstream out(temp, std::ios::trunc);
    out << bytes << '\n';
    out.close();
    if (!out) throw std::runtime_error("could not save node capacity");
    fs::rename(temp, file);
}

Bytes savedCapacity(const fs::path& file) {
    std::ifstream input(file);
    Bytes n = 0;
    std::string token, extra;
    if (!(input >> token) || (input >> extra) || !parseNumber(token, n) || !n)
        throw std::runtime_error("invalid node capacity file: " + file.string());
    return n;
}

// A bounded batch overlaps storage RPCs, including reads on the same shard.
// No unrelated commands or topology changes interleave with a batch.
// Ordered commands share one stream. Mutation callers must use distinct
// pipeline ports and reconcile a failed stream as a whole.
std::vector<std::vector<std::string>> nodePipelineBatch(const std::vector<std::pair<int, std::vector<std::string>>>& requests, int timeoutMs, std::vector<bool>* transportFailures) {
    if (transportFailures) transportFailures->assign(requests.size(), false);
    struct Pending {
        int port = 0, fd = -1;
        unsigned lane = 0;
        std::string outgoing, incoming;
        std::size_t sent = 0, expected = 0;
        std::vector<std::string> answers;
        bool done = false;
    };
    if (requests.size() > readBatchLimit) throw std::logic_error("read batch too large");
    std::vector<Pending> pending(requests.size());
    std::vector<std::vector<std::string>> replies(requests.size());
    std::map<int, unsigned> nextLane;
    std::size_t remaining = requests.size();
    auto finish = [&](std::size_t i, std::string error, bool discard) {
        auto& p = pending[i];
        if (discard) connections.erase({p.port, p.lane});
        if (transportFailures) (*transportFailures)[i] = discard;
        p.done = true;
        if (discard) replies[i].assign(p.expected, error);
        else replies[i] = std::move(p.answers);
        --remaining;
    };
    // If allocation or another unexpected exception escapes, no partial RPC
    // can be mistaken for the reply to a later request on that connection.
    try {
        std::set<ConnectionKey> needed;
        for (std::size_t i = 0; i < requests.size(); ++i) {
            auto& p = pending[i];
            p.port = requests[i].first;
            p.lane = nextLane[p.port]++;
            p.expected = requests[i].second.size();
            if (!p.expected || p.expected > readBatchLimit) throw std::logic_error("invalid pipeline size");
            for (const auto& command : requests[i].second) p.outgoing += command + '\n';
            if (p.lane) needed.emplace(p.port, p.lane);
        }
        // Cap extra read streams across all shards, not just per port.
        // Never evict a stream needed by this batch or the mutation lane.
        constexpr std::size_t maxExtraLanes = 16;
        std::size_t total = needed.size();
        for (const auto& [key, connection] : connections)
            if (key.second && !needed.count(key)) ++total;
        for (auto it = connections.begin(); total > maxExtraLanes && it != connections.end();) {
            if (it->first.second && !needed.count(it->first)) {
                it = connections.erase(it);
                --total;
            } else ++it;
        }
        for (std::size_t i = 0; i < requests.size(); ++i) {
            auto& p = pending[i];
            try { p.fd = acquire(p.port, timeoutMs, p.lane).socket.value; }
            catch (const std::exception& e) { finish(i, "ERR " + std::string(e.what()), true); }
        }
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
        while (remaining) {
            std::vector<pollfd> watch;
            std::vector<std::size_t> indices;
            for (std::size_t i = 0; i < pending.size(); ++i) {
                auto& p = pending[i];
                if (p.done) continue;
                watch.push_back({p.fd, static_cast<short>(p.sent < p.outgoing.size() ? POLLOUT : POLLIN), 0});
                indices.push_back(i);
            }
            const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count();
            if (left <= 0) break;
            int ready = poll(watch.data(), watch.size(), static_cast<int>(left));
            if (ready < 0 && errno == EINTR) continue;
            if (ready < 0) throw std::runtime_error("read batch poll failed");
            if (!ready) break;
            for (std::size_t j = 0; j < watch.size(); ++j) {
                auto i = indices[j];
                auto& p = pending[i];
                auto events = watch[j].revents;
                if (!events) continue;
                try {
                    if (events & (POLLERR | POLLNVAL)) throw std::runtime_error("node read socket failed");
                    if (p.sent < p.outgoing.size()) {
                        if (events & POLLHUP) throw std::runtime_error("node read socket closed");
                        auto n = send(p.fd, p.outgoing.data() + p.sent, p.outgoing.size() - p.sent, MSG_DONTWAIT);
                        if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) continue;
                        if (n < 0) throw socketError(p.port, "read send failed", errno);
                        if (!n) throw std::runtime_error("node read send closed");
                        p.sent += static_cast<std::size_t>(n);
                    } else {
                        char buf[8192];
                        auto n = recv(p.fd, buf, sizeof(buf), MSG_DONTWAIT);
                        if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) continue;
                        if (n < 0) throw socketError(p.port, "read receive failed", errno);
                        if (!n) throw std::runtime_error("node read reply closed");
                        std::string_view chunk(buf, static_cast<std::size_t>(n));
                        while (!chunk.empty()) {
                            auto end = chunk.find('\n');
                            auto length = end == chunk.npos ? chunk.size() : end;
                            if (length > maxLine - p.incoming.size()) throw std::runtime_error("node reply too large");
                            p.incoming.append(chunk.data(), length);
                            if (end == chunk.npos) break;
                            chunk.remove_prefix(length + 1);
                            p.answers.push_back(std::move(p.incoming));
                            p.incoming.clear();
                            if (p.answers.size() == p.expected) {
                                if (!chunk.empty()) throw std::runtime_error("unexpected trailing node reply");
                                finish(i, {}, false);
                                break;
                            }
                        }
                    }
                } catch (const std::exception& e) { finish(i, "ERR " + std::string(e.what()), true); }
            }
        }
        for (std::size_t i = 0; i < pending.size(); ++i)
            if (!pending[i].done) finish(i, "ERR node read batch timeout", true);
    } catch (...) {
        for (const auto& p : pending) if (p.port) connections.erase({p.port, p.lane});
        throw;
    }
    return replies;
}

std::vector<std::string> nodeRequestBatch(const std::vector<std::pair<int, std::string>>& requests, int timeoutMs, std::vector<bool>* transportFailures) {
    std::vector<std::pair<int, std::vector<std::string>>> pipelines;
    for (const auto& [port, command] : requests) pipelines.push_back({port, {command}});
    auto results = nodePipelineBatch(pipelines, timeoutMs, transportFailures);
    std::vector<std::string> replies;
    for (auto& result : results) replies.push_back(std::move(result.at(0)));
    return replies;
}

std::string nodeRequestRaw(int port, std::string request) {
    return exchange(port, std::move(request), 1000, maxLine);
}

} // namespace fastkv::cluster
