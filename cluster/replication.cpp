#include "internal.hpp"

namespace fastkv::cluster {
using namespace std::chrono_literals;

// Live primary->replica mapping is used by the serialized router.
std::map<int, int> mirrors;
std::set<int> needsResync;
std::set<int> uncertainPrimary;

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

namespace {
// Do not write to the standby until the primary accepts the mutation.
// A missing primary reply is ambiguous; reconcile before promotion.
std::string mirrorWrite(int port, int standby, const std::string& request) {
    std::string answer;
    try { answer = nodeRequestRaw(port, request); }
    catch (...) {
        needsResync.insert(port);
        uncertainPrimary.insert(port);
        throw;
    }
    if (answer == "OK" || (request.starts_with("DEL ") && (answer == "0" || answer == "1"))) {
        try {
            auto mirrored = nodeRequestRaw(standby, request);
            if (mirrored != answer) throw std::runtime_error("replica reply differs");
        } catch (const std::exception&) {
            needsResync.insert(port);
            return "ERR replication failed; primary may have committed write";
        }
    }
    return answer;
}
} // namespace

// Mirror mutating commands before acknowledging them to clients.
// Not a consensus protocol: an unacknowledged in-flight write may be lost.
std::string nodeRequest(int port, std::string request) {
    bool mutation = request.starts_with("SET ") || request.starts_with("DEL ");
    auto mirror = mirrors.find(port);
    if (!mutation || mirror == mirrors.end()) return nodeRequestRaw(port, std::move(request));
    if (needsResync.count(port) || !stats(mirror->second))
        return "ERR replica unavailable; write not applied";
    return mirrorWrite(port, mirror->second, request);
}

OwnerWrite tryOwnerWrite(int port, const std::string& key, const std::string& value, Bytes oldSize) {
    auto mirror = mirrors.find(port);
    const bool replicated = mirror != mirrors.end();
    std::optional<Stats> capacity, standby;
    if (replicated && !needsResync.count(port)) {
        // The probes are read-only, with no mutation or topology change
        // interleaved before the serialized capacity decision.
        auto replies = nodeRequestBatch({{port, "STATS"}, {mirror->second, "STATS"}}, 500);
        capacity = parseStats(replies[0]);
        standby = parseStats(replies[1]);
    } else {
        capacity = stats(port);
    }
    if (!capacity) return {};
    const Bytes size = key.size() + value.size();
    const Bytes room = capacity->max - std::min(capacity->used, capacity->max);
    if (size > oldSize && size - oldSize > room) return {capacity, {}};
    if (replicated && (needsResync.count(port) || !standby))
        return {capacity, "ERR replica unavailable; write not applied"};
    auto request = "SET " + key + " " + value;
    auto reply = replicated ? mirrorWrite(port, mirror->second, request) : nodeRequestRaw(port, request);
    return {capacity, std::move(reply)};
}

} // namespace fastkv::cluster
