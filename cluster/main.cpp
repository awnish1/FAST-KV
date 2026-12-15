#include "internal.hpp"

using namespace fastkv::cluster;
using namespace std::chrono_literals;

int main(int argc, char* argv[]) {
    if (argc == 4 && std::string_view(argv[1]) == "resize") {
        std::signal(SIGPIPE, SIG_IGN);
        try { return resizeLocal(argv[2], argv[3]); }
        catch (const std::exception& e) { std::cerr << "Resize: " << e.what() << '\n'; return 1; }
    }
    Bytes percent = 80, capacity = 4096, limit = 2, replicas = 0;
    if (argc < 2 || argc > 6 ||
        (argc >= 3 && !parseNumber(argv[2], percent)) || percent < 1 || percent > 99 ||
        (argc >= 4 && !parseNumber(argv[3], capacity)) || capacity == 0 ||
        (argc >= 5 && !parseNumber(argv[4], limit)) || limit == 0 || limit > maxLocalNodes ||
        (argc == 6 && !parseNumber(argv[5], replicas)) || replicas > 1) {
        std::cerr << "Usage: cluster-manager PATH_TO_FAST_KV [threshold_percent 1..99] [capacity_bytes > 0] [max_nodes 1..32] [replicas 0|1]\n";
        return 1;
    }
    try {
        osConfig = readOSConfig();
        auto binary = fs::canonical(argv[1]);
        fs::create_directories("cluster-data");
        fs::permissions("cluster-data", fs::perms::owner_all);
        FD lock(open("cluster-data/manager.lock", O_RDWR | O_CREAT | O_CLOEXEC, 0600));
        if (lock.value < 0 || flock(lock.value, LOCK_EX | LOCK_NB))
            throw std::runtime_error("Cannot lock cluster-data; another manager may already be running");

        std::signal(SIGINT, requestStop);
        std::signal(SIGTERM, requestStop);
        std::signal(SIGPIPE, SIG_IGN);
        // Round up without overflowing capacity * percent.
        Bytes trigger = capacity / 100 * percent + (capacity % 100 * percent + 99) / 100;
        std::cout << "Scale at " << percent << "% (" << trigger << "/" << capacity << " bytes)" << std::endl;
        Cluster cluster{binary, capacity, static_cast<unsigned>(limit), {}, replicas == 1, {}, {}};
        cluster.restore();
        expiryIndex.load();
        lifetimePolicy.load();
        recoverLifetimeWrite(cluster);
        if (!stopping) recoverMove(cluster);
        Router router;
        auto nextCheck = std::chrono::steady_clock::now();
        auto nextExpireSweep = std::chrono::steady_clock::now();
        while (!stopping) {
            cluster.supervise();
            if (std::chrono::steady_clock::now() >= nextExpireSweep) {
                try { sweepExpired(cluster); }
                catch (const std::exception& e) { std::cerr << "Expiry sweep deferred: " << e.what() << '\n'; }
                nextExpireSweep = std::chrono::steady_clock::now() + 500ms;
            }
            if (cluster.nodes.size() < cluster.limit && std::chrono::steady_clock::now() >= nextCheck) {
                nextCheck = std::chrono::steady_clock::now() + 200ms;
                // Add headroom only when every active node has crossed the threshold.
                bool full = std::all_of(cluster.nodes.begin(), cluster.nodes.end(),
                    [&](const auto& node) {
                        auto st = stats(node->port);
                        if (!st) return false;
                        Bytes localTrigger = st->max / 100 * percent + (st->max % 100 * percent + 99) / 100;
                        return st->used >= localTrigger;
                    });
                if (full) {
                    try { cluster.launch(); }
                    catch (const std::exception& e) {
                        std::cerr << "Scale-out deferred: " << e.what() << '\n';
                        nextCheck = std::chrono::steady_clock::now() + 5s;
                    }
                }
            }
            router.tick(cluster);
        }
    } catch (const std::exception& e) {
        std::cerr << "Manager: " << e.what() << '\n';
        return 1;
    }
}