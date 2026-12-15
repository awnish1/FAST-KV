#include "internal.hpp"

namespace fastkv::cluster {
using namespace std::chrono_literals;

bool Cluster::active(int port) const {
    return std::any_of(nodes.begin(), nodes.end(),
                       [port](const auto& n) { return n->port == port; });
}

    // MOVE journals may refer to a former primary's physical port.
int Cluster::currentPort(int port) const {
    for (std::size_t i = 0; i < nodes.size(); ++i) {
        if (nodes[i]->port == port) return port;
        if (replication && replicas[i]->port == port) return nodes[i]->port;
    }
    throw std::runtime_error("port does not belong to an active shard");
}

int Cluster::launch() {
    if (nodes.size() >= limit) throw std::runtime_error("cluster capacity reached");
    unsigned slot = static_cast<unsigned>(nodes.size());
    int base = firstPort + static_cast<int>(slot);
    int backup = firstReplicaPort + static_cast<int>(slot);
    int activePort = replication ? loadActivePort(slot) : base;
    int standbyPort = activePort == base ? backup : base;
    auto primary = std::make_unique<Node>();
    primary->port = activePort;
    auto dir = nodeDir(activePort);
    fs::create_directories(dir);
    auto file = dir / "capacity.bytes";
    if (!fs::exists(file)) saveCapacity(file, capacity);
    start(*primary, binary, dir, savedCapacity(file));
    if (stopping) throw std::runtime_error("manager stopping");
    std::unique_ptr<Node> standby;
    if (replication) {
        standby = std::make_unique<Node>();
        standby->port = standbyPort;
        seedStandby(activePort, standbyPort);
        start(*standby, binary, nodeDir(standbyPort), savedCapacity(nodeDir(standbyPort) / "capacity.bytes"));
        if (stopping) throw std::runtime_error("manager stopping");
    }
    nodes.push_back(std::move(primary));
    if (replication) {
        replicas.push_back(std::move(standby));
        mirrors[activePort] = standbyPort;
    }
    promotions.push_back(0);
    return activePort;
}

void Cluster::restore() {
    unsigned count = 1;
    for (unsigned id = 2; id <= maxLocalNodes; ++id) {
        auto dir = fs::path("cluster-data") / ("node-" + std::to_string(id));
        if (fs::exists(dir / "data/appendonly.log") || fs::exists(dir / "capacity.bytes")) {
            if (id != count + 1 || id > limit)
                throw std::runtime_error("existing nodes exceed limit or node directory is missing");
            count = id;
        }
    }
    while (nodes.size() < count) launch();
}

// This operation requires local filesystem ownership, and is never routed from TCP.
int resizeLocal(std::string_view portText, std::string_view sizeText) {
    Bytes port, size;
    if (!parseNumber(portText, port) || !parseNumber(sizeText, size) || !size)
        throw std::runtime_error("Usage: cluster-manager resize NODE_PORT NEW_BYTES");
    unsigned slot;
    if (port >= firstPort && port < firstPort + maxLocalNodes)
        slot = static_cast<unsigned>(port - firstPort);
    else if (port >= firstReplicaPort && port < firstReplicaPort + maxLocalNodes)
        slot = static_cast<unsigned>(port - firstReplicaPort);
    else throw std::runtime_error("invalid node port");
    auto runningDir = nodeDir(loadActivePort(slot));
    auto file = runningDir / "capacity.bytes";
    if (!fs::exists(file)) throw std::runtime_error("no managed node in this working directory");
    FD running(open("cluster-data/manager.lock", O_RDWR | O_CLOEXEC));
    if (running.value < 0 || flock(running.value, LOCK_EX | LOCK_NB) == 0 ||
        (errno != EWOULDBLOCK && errno != EAGAIN))
        throw std::runtime_error("no running manager in this directory");
    FD guard(open("cluster-data/resize.lock", O_RDWR | O_CREAT | O_CLOEXEC, 0600));
    if (guard.value < 0 || flock(guard.value, LOCK_EX))
        throw std::runtime_error("cannot lock resize operation");
    int activePort = loadActivePort(slot);
    int standbyPort = activePort == firstPort + static_cast<int>(slot) ?
                      firstReplicaPort + static_cast<int>(slot) : firstPort + static_cast<int>(slot);
    auto current = stats(activePort);
    if (!current) throw std::runtime_error("node unavailable");
    if (size < std::max(savedCapacity(file), current->max))
        throw std::runtime_error("only increases are supported");
    saveCapacity(file, size);
    auto reply = nodeRequestRaw(activePort, "RELOADCAP");
    auto applied = stats(activePort);
    if (reply != "OK" || !applied || applied->max != size)
        throw std::runtime_error("budget saved; live change unconfirmed");
    auto standbyFile = nodeDir(standbyPort) / "capacity.bytes";
    if (fs::exists(standbyFile)) {
        saveCapacity(standbyFile, size);
        auto standbyReply = nodeRequestRaw(standbyPort, "RELOADCAP");
        auto s = stats(standbyPort);
        if (standbyReply != "OK" || !s || s->max != size)
            throw std::runtime_error("primary resized; standby live change unconfirmed");
    }
    std::cout << "OK port=" << activePort << " max_bytes=" << size << '\n';
    return 0;
}

} // namespace fastkv::cluster
