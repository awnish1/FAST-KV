#include "internal.hpp"

namespace fastkv::cluster {
using namespace std::chrono_literals;

void Cluster::restart(Node& node) {
    using Clock = std::chrono::steady_clock;
    auto now = Clock::now();
    if (node.alive() || now < node.retryAfter) return;
    if (node.restartFailures >= 5)
        throw std::runtime_error("node " + std::to_string(node.port) + " repeatedly failed to restart");
    ++node.restartFailures;
    std::cerr << "SUPERVISOR crash port=" << node.port
              << " attempt=" << node.restartFailures << "\n";
    try {
        auto dir = nodeDir(node.port);
        start(node, binary, dir, savedCapacity(dir / "capacity.bytes"));
        ++node.totalRestarts;
        std::cout << "SUPERVISOR recovered port=" << node.port
                  << " pid=" << node.pid << "\n";
    } catch (const std::exception& e) {
        node.terminate();
        node.retryAfter = Clock::now() + std::chrono::seconds(1u << node.restartFailures);
        std::cerr << "SUPERVISOR restart failed port=" << node.port
                  << " reason=" << e.what() << "\n";
    }
}

    // A crash promotes an in-sync standby; if no trustworthy standby exists,
    // the active node is restarted from its own AOF instead.
void Cluster::supervise() {
    using Clock = std::chrono::steady_clock;
    auto now = Clock::now();
    for (std::size_t i = 0; i < nodes.size(); ++i) {
        auto& primary = *nodes[i];
        if (uncertainPrimary.count(primary.port)) {
            // A timed-out mutation may still be running even though its
            // socket has closed. Quiesce the writer before replay/reseeding.
            primary.terminate();
            restart(primary);
            if (!primary.alive()) continue;
            uncertainPrimary.erase(primary.port);
        } else if (!primary.alive()) {
            if (replication && replicas[i]->alive() &&
                stats(replicas[i]->port) && !needsResync.count(primary.port)) {
                int old = primary.port;
                int replacement = replicas[i]->port;
                saveActivePort(static_cast<unsigned>(i), replacement);
                std::swap(nodes[i], replicas[i]);
                mirrors.erase(old);
                mirrors[replacement] = old;
                needsResync.erase(old);
                ++promotions[i];
                std::cout << "FAILOVER shard=" << i + 1 << " old=" << old
                          << " promoted=" << replacement << "\n";
            } else {
                restart(primary);
            }
        } else if (primary.startedAt != Clock::time_point{} &&
                   now - primary.startedAt >= 60s) {
            primary.restartFailures = 0;
        }
        if (!replication || !nodes[i]->alive()) continue;
        auto& leader = *nodes[i];
        auto& standby = *replicas[i];
        // Process exits and known divergence are checked every iteration.
        // A live standby only needs a periodic RPC heartbeat; every
        // mirrored mutation still performs its own fresh preflight.
        if (standby.alive() && !needsResync.count(leader.port) &&
            (now < standby.nextHealthCheck || stats(standby.port))) {
            if (now >= standby.nextHealthCheck)
                standby.nextHealthCheck = Clock::now() + 100ms;
            if (standby.startedAt != Clock::time_point{} &&
                now - standby.startedAt >= 60s) standby.restartFailures = 0;
            continue;
        }
        if (Clock::now() < standby.retryAfter) continue;
        // Stop a possibly divergent standby before rewriting its AOF.
        standby.terminate();
        try {
            seedStandby(leader.port, standby.port);
            restart(standby);
            if (standby.alive() && stats(standby.port)) {
                needsResync.erase(leader.port);
                std::cout << "REPLICA synchronized shard=" << i + 1
                          << " port=" << standby.port << "\n";
            }
        } catch (const std::exception& e) {
            std::cerr << "REPLICA sync failed: " << e.what() << "\n";
            standby.retryAfter = Clock::now() + 2s;
        }
    }
}

} // namespace fastkv::cluster
