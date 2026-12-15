#include "internal.hpp"

namespace fastkv::cluster {
using namespace std::chrono_literals;

std::optional<Stats> stats(int port) {
    FD fd(socket(AF_INET, SOCK_STREAM, 0));
    if (fd.value < 0) return {};
    timeval timeout{0, 500000};
    if (setsockopt(fd.value, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) ||
        setsockopt(fd.value, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout))) return {};
    auto address = addressFor(port);
    if (connect(fd.value, reinterpret_cast<sockaddr*>(&address), sizeof(address))) return {};

    std::string_view request = "STATS\n";
    while (!request.empty()) {
        auto n = send(fd.value, request.data(), request.size(), 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return {};
        request.remove_prefix(static_cast<std::size_t>(n));
    }

    std::string reply;
    char buf[128];
    while (reply.find('\n') == std::string::npos) {
        auto n = recv(fd.value, buf, sizeof(buf), 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0 || reply.size() + n > 256) return {};
        reply.append(buf, static_cast<std::size_t>(n));
    }
    std::string_view line(reply.data(), reply.find('\n'));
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

bool Node::alive() {
    if (pid < 0) return false;
    int status;
    pid_t r;
    do { r = waitpid(pid, &status, WNOHANG); } while (r < 0 && errno == EINTR);
    if (r == 0) return true;
    pid = -1;
    return false;
}

void Node::terminate() {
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

std::string nodeRequestRaw(int port, std::string request) {
    FD fd(socket(AF_INET, SOCK_STREAM, 0));
    timeval limit{1, 0};
    auto addr = addressFor(port);
    if (fd.value < 0 ||
        setsockopt(fd.value, SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof(limit)) ||
        setsockopt(fd.value, SOL_SOCKET, SO_SNDTIMEO, &limit, sizeof(limit)) ||
        connect(fd.value, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)))
        throw std::runtime_error("node unavailable: " + std::to_string(port));
    request += '\n';
    std::size_t offset = 0;
    while (offset < request.size()) {
        auto n = send(fd.value, request.data() + offset, request.size() - offset, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) throw std::runtime_error("node send failed; outcome unknown");
        offset += static_cast<std::size_t>(n);
    }
    std::string response;
    char buf[8192];
    while (response.size() <= maxLine) {
        auto n = recv(fd.value, buf, sizeof(buf), 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) throw std::runtime_error("node reply lost; outcome unknown");
        response.append(buf, static_cast<std::size_t>(n));
        if (response.back() == '\n') { response.pop_back(); return response; }
    }
    throw std::runtime_error("node reply too large");
}

} // namespace fastkv::cluster
