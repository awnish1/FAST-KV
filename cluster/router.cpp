#include "internal.hpp"

namespace fastkv::cluster {
using namespace std::chrono_literals;

Router::Router() {
    int one = 1;
    auto addr = addressFor(routerPort);
    if (listener.value < 0 ||
        setsockopt(listener.value, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)) ||
        bind(listener.value, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) ||
        listen(listener.value, 128))
        throw std::runtime_error("cannot listen on localhost:7001");
    makeNonblocking(listener.value);
    std::cout << "ROUTER listening on 127.0.0.1:7001" << std::endl;
}

Router::~Router() { for (auto& entry : clients) close(entry.first); }

void Router::tick(Cluster& cluster) {
    std::vector<pollfd> watch{{listener.value, POLLIN, 0}};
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
    for (auto& [fd,c] : clients) {
        if (c.output.empty()) {
            auto end = c.input.find('\n');
            if ((end == std::string::npos ? c.input.size() : end) > maxLine) {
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
    int n = poll(watch.data(), watch.size(), 100);
    if (n < 0 && errno != EINTR) throw std::runtime_error("router poll failed");
    if (n <= 0) return;
    if (watch.front().revents & POLLIN) {
        int fd = accept(listener.value,nullptr,nullptr);
        if (fd >= 0) {
            if (clients.size() >= 128) close(fd);
            else { makeNonblocking(fd); clients.try_emplace(fd); }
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
