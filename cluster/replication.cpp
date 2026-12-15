#include "internal.hpp"

namespace fastkv::cluster {
using namespace std::chrono_literals;

// Live primary->replica mapping is used by the serialized router.
std::map<int, int> mirrors;
std::set<int> needsResync;

// Copy the complete append-only log only while the standby process is stopped.
// Router operations are serialized on the manager's event loop.
void seedStandby(int fromPort, int toPort) {
    auto sourceDir = nodeDir(fromPort);
    auto targetDir = nodeDir(toPort);
    fs::create_directories(targetDir / "data");
    fs::copy_file(sourceDir / "capacity.bytes", targetDir / "capacity.bytes",
                  fs::copy_options::overwrite_existing);
    auto log = sourceDir / "data/appendonly.log";
    auto copy = targetDir / "data/appendonly.log";
    if (fs::exists(log)) {
        auto temp = copy.string() + ".copying";
        fs::copy_file(log, temp, fs::copy_options::overwrite_existing);
        fs::rename(temp, copy);
    } else {
        fs::remove(copy);
    }
}

// Mirror mutating commands before acknowledging them to clients.
// Not a consensus protocol: an unacknowledged in-flight write may be lost.
std::string nodeRequest(int port, std::string request) {
    bool mutation = request.starts_with("SET ") || request.starts_with("DEL ");
    auto mirror = mirrors.find(port);
    if (!mutation || mirror == mirrors.end()) return nodeRequestRaw(port, std::move(request));
    if (needsResync.count(port) || !stats(mirror->second))
        return "ERR replica unavailable; write not applied";
    auto answer = nodeRequestRaw(port, request);
    if (answer == "OK" || (request.starts_with("DEL ") && (answer == "0" || answer == "1"))) {
        try {
            auto mirrored = nodeRequestRaw(mirror->second, request);
            if (mirrored != answer) throw std::runtime_error("replica reply differs");
        } catch (const std::exception&) {
            needsResync.insert(port);
            return "ERR replication failed; primary may have committed write";
        }
    }
    return answer;
}

} // namespace fastkv::cluster
