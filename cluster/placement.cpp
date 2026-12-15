#include "internal.hpp"

namespace fastkv::cluster {
using namespace std::chrono_literals;

// Only the router writes to the nodes during migration. Its single event loop
// finishes one command before dispatching the next, including MOVE.
const fs::path pendingMove = "cluster-data/pending-move";

bool existsOn(int port, const std::string& key) {
    auto reply = nodeRequest(port, "EXISTS " + key);
    if (reply != "0" && reply != "1") throw std::runtime_error("invalid EXISTS reply");
    return reply == "1";
}

void finishMove(const std::string& key, int source, int dest,
                const std::optional<std::string>& updatedValue) {
    if (existsOn(source, key)) {
        auto value = updatedValue ? *updatedValue : nodeRequest(source, "GET " + key);
        if (!existsOn(dest, key)) {
            auto s = stats(dest);
            if (!s || s->used > s->max || key.size() + value.size() > s->max - s->used)
                throw std::runtime_error("insufficient destination capacity");
            if (nodeRequest(dest, "SET " + key + " " + value) != "OK")
                throw std::runtime_error("destination rejected move");
        }
        if (nodeRequest(dest, "GET " + key) != value)
            throw std::runtime_error("destination verification failed");
        if (nodeRequest(source, "DEL " + key) != "1")
            throw std::runtime_error("source deletion failed");
    } else if (!existsOn(dest, key)) {
        throw std::runtime_error("migrating key missing on both nodes");
    }
    if (updatedValue && nodeRequest(dest, "GET " + key) != *updatedValue)
        throw std::runtime_error("updated value verification failed");
    fs::remove(pendingMove);
}

void recoverMove(const Cluster& cluster) {
    if (!fs::exists(pendingMove)) return;
    std::ifstream input(pendingMove);
    int source, dest;
    std::string key, value, extra;
    if (!(input >> source >> dest >> key) || source == dest)
        throw std::runtime_error("invalid pending-move journal");
    source = cluster.currentPort(source);
    dest = cluster.currentPort(dest);
    if (source == dest) throw std::runtime_error("invalid pending-move journal");
    std::optional<std::string> update;
    if (input >> value) update = value;
    if (input >> extra) throw std::runtime_error("invalid pending-move journal");
    finishMove(key, source, dest, update);
}

std::string moveKey(const std::string& key, int source, int dest,
                    const std::optional<std::string>& update) {
    bool from = existsOn(source,key), to = existsOn(dest,key);
    if (from && to) return "ERR duplicate key";
    if (!from) return to ? "OK" : "ERR key missing";
    auto value = update ? *update : nodeRequest(source, "GET " + key);
    auto s = stats(dest);
    if (!s) return "ERR destination unavailable";
    if (s->used > s->max || key.size() + value.size() > s->max - s->used)
        return "ERR insufficient destination capacity";
    // Publish a complete intent before changing either node.
    auto temp = pendingMove.string() + ".tmp";
    std::ofstream journal(temp, std::ios::trunc);
    journal << source << ' ' << dest << ' ' << key;
    if (update) journal << ' ' << *update;
    journal << '\n';
    journal.close();
    if (!journal) throw std::runtime_error("cannot record migration");
    fs::rename(temp, pendingMove);
    finishMove(key, source, dest, update);
    return "OK";
}

Bytes freeBytes(const Stats& node) {
    return node.max - std::min(node.used, node.max);
}

int findOwner(const Cluster& cluster, const std::string& key) {
    int owner = 0;
    for (const auto& node : cluster.nodes) {
        if (!existsOn(node->port, key)) continue;
        if (owner) throw std::runtime_error("key exists on multiple nodes");
        owner = node->port;
    }
    return owner;
}

std::string placeValue(const std::string& key, const std::string& value,
                       int owner, const std::optional<std::string>& previous, Cluster& cluster) {
    Bytes size = key.size() + value.size();
    Bytes largest = cluster.capacity;
    int target = 0;
    Bytes bestFree = 0;
    for (const auto& node : cluster.nodes) {
        auto current = stats(node->port);
        if (!current) return "ERR unable to read node capacities";
        largest = std::max(largest, current->max);
        Bytes room = freeBytes(*current);
        if (node->port == owner) {
            Bytes oldSize = key.size() + previous->size();
            if (size <= oldSize || size - oldSize <= room)
                return nodeRequest(owner, "SET " + key + " " + value);
        } else if (room >= size && room > bestFree) {
            bestFree = room;
            target = node->port;
        }
    }
    if (!target) {
        if (size > largest) return "ERR key exceeds node capacity";
        if (size > cluster.capacity || cluster.nodes.size() >= cluster.limit)
            return "ERR cluster capacity reached";
        target = cluster.launch();
    }
    if (owner) return moveKey(key, owner, target, value);
    return nodeRequest(target, "SET " + key + " " + value);
}

} // namespace fastkv::cluster
