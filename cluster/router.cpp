#include "internal.hpp"

#include <netinet/tcp.h>

namespace fastkv::cluster {
using namespace std::chrono_literals;

namespace {
constexpr std::size_t descriptorReserve = 128;
constexpr std::size_t acceptBudget = 64;
constexpr std::size_t dispatchBudget = 128;

std::size_t routerClientLimit() {
    Bytes requested = 1024;
    if (const char* text = std::getenv("FASTKV_ROUTER_MAX_CLIENTS")) {
        if (!parseNumber(text, requested) || requested < 1 || requested > 4096)
            throw std::runtime_error("FASTKV_ROUTER_MAX_CLIENTS must be 1..4096");
    }
    struct rlimit limits{};
    if (getrlimit(RLIMIT_NOFILE, &limits) != 0)
        throw std::runtime_error("cannot read router descriptor limit");
    if (limits.rlim_cur != RLIM_INFINITY) {
        if (limits.rlim_cur <= descriptorReserve)
            throw std::runtime_error("router needs more than 128 file descriptors; raise ulimit -n");
        requested = std::min<Bytes>(requested, limits.rlim_cur - descriptorReserve);
    }
    return static_cast<std::size_t>(requested);
}
}

Router::Router() {
    clientLimit = routerClientLimit();
    int one = 1;
    auto addr = addressFor(routerPort);
    if (listener.value < 0 ||
        fcntl(listener.value, F_SETFD, FD_CLOEXEC) < 0 ||
        setsockopt(listener.value, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)) ||
        bind(listener.value, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) ||
        listen(listener.value, SOMAXCONN))
        throw std::runtime_error("cannot listen on localhost:7001");
    makeNonblocking(listener.value);
    std::cout << "ROUTER listening on 127.0.0.1:7001 max_clients=" << clientLimit << std::endl;
}

Router::~Router() { for (auto& entry : clients) close(entry.first); }

void Router::tick(Cluster& cluster) {
    std::vector<pollfd> watch{{std::chrono::steady_clock::now() >= acceptRetry ? listener.value : -1, POLLIN, 0}};
    watch.reserve(clients.size() + 1);
    std::vector<std::string> batchLines;
    std::string batchOp;
    std::vector<Client*> batchClients;
    auto flushBatch = [&] {
        if (batchLines.empty()) return;
        const auto before = std::chrono::steady_clock::now();
        std::vector<std::string> replies;
        try { replies = batchOp == "SET" ? routeWriteBatch(batchLines, cluster) : routeReadBatch(batchLines, cluster); }
        catch (const std::exception& e) { replies.assign(batchLines.size(), "ERR " + std::string(e.what())); }
        const auto elapsed = std::chrono::steady_clock::now() - before;
        for (std::size_t i = 0; i < batchLines.size(); ++i) {
            metrics.record(batchLines[i], replies[i], elapsed);
            batchClients[i]->output = std::move(replies[i]);
            batchClients[i]->output += '\n';
        }
        batchLines.clear();
        batchClients.clear();
    };
    // Rotate the starting point and bound dispatch work before polling again.
    auto it = clients.upper_bound(lastServed);
    std::size_t dispatched = 0;
    bool deferred = false;
    for (std::size_t examined = 0; examined < clients.size(); ++examined) {
        if (it == clients.end()) it = clients.begin();
        auto& [fd, c] = *it++;
        if (c.output.empty() && !c.input.empty()) {
            auto end = c.input.find('\n');
            const bool oversized = (end == std::string::npos ? c.input.size() : end) > maxLine;
            if (!oversized && end == std::string::npos) continue;
            if (dispatched == dispatchBudget) { deferred = true; break; }
            ++dispatched;
            lastServed = fd;
            if (oversized) {
                flushBatch();
                c.output = "ERR request too large\n";
                c.closing = true;
            } else if (end != std::string::npos) {
                std::string request = c.input.substr(0, end);
                c.input.erase(0,end + 1);
                std::istringstream parsed(request);
                std::string operation, extra;
                parsed >> operation;
                for (char& ch : operation)
                    ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
                if (operation == "GET" || (operation == "SET" && cluster.nodes.size() > 1)) {
                    if (batchOp != operation) flushBatch();
                    batchOp = operation;
                    batchLines.push_back(std::move(request));
                    batchClients.push_back(&c);
                    if (batchLines.size() == readBatchLimit) flushBatch();
                    continue;
                }
                // Other operations are barriers, including monitoring.
                flushBatch();
                const bool isMetrics = operation == "METRICS";
                const auto before = std::chrono::steady_clock::now();
                try {
                    if (isMetrics) {
                        c.output = (parsed >> extra) ? "ERR METRICS takes no arguments" : metrics.snapshot();
                    } else c.output = route(request, cluster);
                } catch (const std::exception& e) {
                    c.output = "ERR " + std::string(e.what());
                }
                if (!isMetrics) metrics.record(request, c.output, std::chrono::steady_clock::now() - before);
                c.output += '\n';
            }
        }
    }
    flushBatch();
    for (auto& [fd,c] : clients) {
        short events = c.output.empty() ? POLLIN : POLLOUT;
        watch.push_back({fd, events, 0});
    }
    int n = poll(watch.data(), watch.size(), deferred ? 0 : 100);
    if (n < 0 && errno != EINTR) throw std::runtime_error("router poll failed");
    if (n <= 0) return;
    if (watch.front().revents & POLLIN) {
        for (std::size_t i = 0; i < acceptBudget; ++i) {
            FD accepted(accept(listener.value, nullptr, nullptr));
            int fd = accepted.value;
            if (fd < 0) {
                if (errno == EINTR || errno == ECONNABORTED) continue;
                if (errno != EAGAIN && errno != EWOULDBLOCK)
                    acceptRetry = std::chrono::steady_clock::now() + 100ms;
                break;
            }
            if (clients.size() >= clientLimit) continue;
            int one = 1;
            try { makeNonblocking(fd); }
            catch (const std::runtime_error&) { continue; }
            if (fcntl(fd, F_SETFD, FD_CLOEXEC) < 0 ||
                setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one))) continue;
            clients.try_emplace(fd);
            accepted.value = -1;
        }
    }
    for (std::size_t i=1; i<watch.size(); ++i) {
        auto [fd, interest, events] = watch[i];
        if (!events) continue;
        Client& c = clients.at(fd);
        bool lost = events & (POLLERR | POLLNVAL);
        if (!lost && !c.output.empty()) {
            auto count = send(fd,c.output.data()+c.sent,c.output.size()-c.sent,0);
            if (count > 0) {
                c.sent += static_cast<std::size_t>(count);
                if (c.sent == c.output.size()) {
                    c.output.clear(); c.sent = 0; lost = c.closing;
                }
            } else lost = count == 0 || (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK);
        } else if (!lost) {
            char buf[4096];
            auto count = recv(fd,buf,sizeof(buf),0);
            if (count > 0) c.input.append(buf,static_cast<std::size_t>(count));
            else lost = count == 0 || (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK);
        }
        if (lost) { close(fd); clients.erase(fd); }
    }
}

} // namespace fastkv::cluster
