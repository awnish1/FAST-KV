#include "internal.hpp"

namespace fastkv::cluster {
using namespace std::chrono_literals;

// Time-limited keys are coordinated by the manager, not by individual shards.
// The absolute expiry timestamp follows the logical key when its physical home changes.
// Metadata is stored atomically in cluster-data, so restarts do not reset the timer.
Bytes unixMillis() {
    return static_cast<Bytes>(std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count());
}

void ExpiryIndex::load() {
    std::ifstream in(path);
    if (!in) {
        if (fs::exists(path)) throw std::runtime_error("cannot read expiry metadata");
        return;
    }
    std::map<std::string, Bytes> parsed;
    std::string key, number, extra;
    while (in >> key >> number) {
        Bytes until = 0;
        if (key.empty() || !parseNumber(number, until) || until == 0 ||
            key.find_first_of("\r\n \t") != std::string::npos)
            throw std::runtime_error("corrupt expiry metadata");
        parsed[key] = until;
    }
    if (!in.eof()) throw std::runtime_error("corrupt expiry metadata");
    deadline = std::move(parsed);
}

void ExpiryIndex::replace(std::map<std::string, Bytes> next) {
    auto temp = path.string() + ".tmp";
    std::ofstream out(temp, std::ios::binary | std::ios::trunc);
    if (!out) throw std::runtime_error("cannot create expiry metadata");
    for (const auto& [key, until] : next) out << key << ' ' << until << '\n';
    out.close();
    if (!out) throw std::runtime_error("cannot save expiry metadata");
    fs::rename(temp, path);
    deadline = std::move(next);
}

void ExpiryIndex::set(const std::string& key, Bytes until) {
    auto current = deadline.find(key);
    if (current != deadline.end() && current->second == until) return;
    auto next = deadline;
    next[key] = until;
    replace(std::move(next));
}

bool ExpiryIndex::clear(const std::string& key) {
    if (!deadline.count(key)) return false;
    auto next = deadline;
    next.erase(key);
    replace(std::move(next));
    return true;
}

ExpiryIndex expiryIndex;

void LifetimePolicy::load() {
    std::ifstream input(path);
    if (!input) {
        if (fs::exists(path)) throw std::runtime_error("cannot read default TTL policy");
        seconds.reset();
        return;
    }
    std::string value, trailing;
    if (!(input >> value) || (input >> trailing))
        throw std::runtime_error("corrupt default TTL policy");
    if (value == "never") { seconds.reset(); return; }
    Bytes parsed = 0;
    if (!parseNumber(value, parsed) || parsed == 0 || parsed > 3153600000ULL)
        throw std::runtime_error("corrupt default TTL policy");
    seconds = parsed;
}

void LifetimePolicy::save(std::optional<Bytes> next) {
    auto temporary = path.string() + ".tmp";
    std::ofstream out(temporary, std::ios::binary | std::ios::trunc);
    if (!out) throw std::runtime_error("cannot create default TTL policy");
    out << (next ? std::to_string(*next) : "never") << '\n';
    out.close();
    if (!out) throw std::runtime_error("cannot save default TTL policy");
    fs::rename(temporary, path);
    seconds = next;
}

LifetimePolicy lifetimePolicy;

// Each reusable intent covers one outstanding write or distinct-key batch. It is written before SET and
// contains an absolute deadline; retrying it after a manager crash cannot
// accidentally reset a finite TTL. Not a replacement for fsync-based WAL or
// multi-process transactional storage.
struct LifetimeIntent {
    const fs::path path, legacy;
    LifetimeIntent(fs::path file = "cluster-data/lifetime.intent",
                   fs::path old = "cluster-data/pending_lifetime_write")
        : path(std::move(file)), legacy(std::move(old)) {}
    FD file{-1};
    bool initialized = false;
    bool pending = false;
    bool legacyPending = false;

    void initialize() {
        if (initialized) return;
        legacyPending = !legacy.empty() && fs::exists(legacy);
        pending = fs::exists(path) && fs::file_size(path) != 0;
        if (legacyPending && pending)
            throw std::runtime_error("multiple pending lifetime intents");
        initialized = true;
    }

    void openFile() {
        if (file.value >= 0) return;
        file.value = open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0600);
        if (file.value < 0) throw std::runtime_error("cannot open lifetime intent");
    }

    void record(const std::string& key, const std::string& value,
                std::optional<Bytes> deadline) {
        std::ostringstream out;
        out << std::quoted(key) << ' ' << std::quoted(value) << ' '
            << (deadline ? std::to_string(*deadline) : "never") << '\n';
        publish(out.str());
    }

    void recordBatch(const std::vector<std::pair<std::string, std::string>>& writes) {
        if (writes.empty() || writes.size() > readBatchLimit)
            throw std::logic_error("invalid lifetime batch size");
        if (writes.size() == 1) { record(writes.front().first, writes.front().second, {}); return; }
        std::ostringstream out;
        out << "BATCH " << writes.size();
        for (const auto& [key, value] : writes)
            out << ' ' << std::quoted(key) << ' ' << std::quoted(value);
        out << '\n';
        publish(out.str());
    }

    void publish(const std::string& entry) {
        initialize();
        if (pending || legacyPending) throw std::runtime_error("unresolved lifetime intent");
        openFile();
        // Publish a complete record before sending any node mutation.
        pending = true;
        std::size_t offset = 0;
        while (offset < entry.size()) {
            auto n = write(file.value, entry.data() + offset, entry.size() - offset);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) throw std::runtime_error("cannot write lifetime intent");
            offset += static_cast<std::size_t>(n);
        }
    }

    void clear() {
        if (legacyPending) {
            fs::remove(legacy);
            legacyPending = false;
        }
        if (!pending) return;
        openFile();
        int result;
        do { result = ftruncate(file.value, 0); } while (result < 0 && errno == EINTR);
        if (result < 0) throw std::runtime_error("cannot clear lifetime intent");
        pending = false;
    }

    std::optional<std::string> readPending() {
        initialize();
        if (!pending && !legacyPending) return {};
        std::ifstream input(legacyPending ? legacy : path, std::ios::binary);
        if (!input) throw std::runtime_error("cannot read lifetime intent");
        std::string entry;
        std::getline(input, entry);
        if (input.bad()) throw std::runtime_error("cannot read lifetime intent");
        if (!legacyPending && input.eof()) {
            // An incomplete record cannot have started a node mutation.
            input.close();
            clear();
            return {};
        }
        if (input.fail() || input.peek() != std::char_traits<char>::eof() || input.bad())
            throw std::runtime_error("corrupt pending lifetime write");
        return entry;
    }
};
LifetimeIntent lifetimeIntent;
namespace {
std::array<std::unique_ptr<LifetimeIntent>, maxLocalNodes> shardIntents;
bool shardIntentsInitialized = false;
std::size_t shardSlot(int port) {
    return static_cast<std::size_t>(port >= firstReplicaPort ? port - firstReplicaPort : port - firstPort);
}
fs::path shardIntentPath(std::size_t slot) {
    return fs::path("cluster-data") / ("lifetime-shard-" + std::to_string(slot + 1) + ".intent");
}
LifetimeIntent& shardIntent(std::size_t slot) {
    auto& intent = shardIntents.at(slot);
    if (!intent) intent = std::make_unique<LifetimeIntent>(shardIntentPath(slot), fs::path{});
    return *intent;
}
} // namespace

// Remove the physical key (and its replica copy) once the absolute deadline passes.
// On failure, leave the deadline recorded so a later sweep can retry.
void expireOne(Cluster& cluster, const std::string& key) {
    auto it = expiryIndex.deadline.find(key);
    if (it == expiryIndex.deadline.end() || it->second > unixMillis()) return;
    int owner = findOwner(cluster, key);
    if (owner) {
        auto result = nodeRequest(owner, "DEL " + key);
        if (result != "1" && result != "0")
            throw std::runtime_error("expiration deletion failed: " + result);
    }
    forgetOwner(key);
    expiryIndex.clear(key);
}

void sweepExpired(Cluster& cluster) {
    std::vector<std::string> due;
    Bytes now = unixMillis();
    for (const auto& [key, until] : expiryIndex.deadline) {
        if (until <= now) due.push_back(key);
        if (due.size() == 32) break; // Bound reactor latency per sweep.
    }
    for (const auto& key : due) expireOne(cluster, key);
}

// Commit a value and its lifetime as a single router operation. An intent
// allows recovery if the manager exits between the node write and TTL update.
std::string writeWithLifetime(Cluster& cluster, const std::string& key,
                              const std::string& value,
                              std::optional<Bytes> deadline) {
    expireOne(cluster, key);
    int owner = cachedOwnerPort(cluster, key);
    std::optional<std::string> oldValue;
    if (owner) {
        auto reply = nodeRequest(owner, "GET " + key);
        if (!reply.empty() && reply != "(nil)" &&
            reply.find_first_of(" \t\r\n") == std::string::npos)
            oldValue = std::move(reply);
    }
    if (!oldValue) {
        owner = findOwner(cluster, key);
        if (owner) oldValue = nodeRequest(owner, "GET " + key);
    }
    lifetimeIntent.record(key, value, deadline);
    // A verified, non-growing update cannot consume additional logical capacity.
    // Keep the replica preflight and mutation acknowledgement in nodeRequest.
    const bool nonGrowing = owner && oldValue && !deadline &&
        !expiryIndex.deadline.count(key) && !oldValue->empty() &&
        oldValue->find_first_of(" \t\r\n") == std::string::npos &&
        value.size() <= oldValue->size();
    auto result = nonGrowing ? nodeRequest(owner, "SET " + key + " " + value)
                             : placeValue(key, value, owner, oldValue, cluster);
    if (nonGrowing && result != "OK") forgetOwner(key);
    if (result != "OK") { lifetimeIntent.clear(); return result; }
    if (deadline) expiryIndex.set(key, *deadline);
    else expiryIndex.clear(key);
    if (deadline && *deadline <= unixMillis()) expireOne(cluster, key);
    lifetimeIntent.clear();
    return "OK";
}

static bool validIntentToken(const std::string& token) {
    return !token.empty() && token.find_first_of(" \t\r\n") == std::string::npos;
}

static void replayIntent(Cluster& cluster, const std::string& key, const std::string& value,
                         std::optional<Bytes> deadline) {
    // Do not repeat a write whose deadline has already elapsed: remove key.
    if (deadline && *deadline <= unixMillis()) {
        int owner = findOwner(cluster, key);
        if (owner) {
            auto result = nodeRequest(owner, "DEL " + key);
            if (result != "1" && result != "0")
                throw std::runtime_error("pending expiration delete failed");
        }
        forgetOwner(key);
        expiryIndex.clear(key);
        return;
    }
    int owner = findOwner(cluster, key);
    std::optional<std::string> oldValue;
    if (owner) oldValue = nodeRequest(owner, "GET " + key);
    auto reply = placeValue(key, value, owner, oldValue, cluster);
    if (reply != "OK") throw std::runtime_error("pending lifetime recovery failed: " + reply);
    if (deadline) expiryIndex.set(key, *deadline); else expiryIndex.clear(key);
}

static void recoverIntent(Cluster& cluster, LifetimeIntent& intent) {
    auto entry = intent.readPending();
    if (!entry) return;
    std::istringstream input(*entry);
    std::string key, value, expiration, extra;
    if (entry->starts_with("BATCH ")) {
        std::string tag;
        std::size_t count = 0;
        if (!(input >> tag >> count) || count < 2 || count > readBatchLimit)
            throw std::runtime_error("corrupt pending lifetime batch");
        std::vector<std::pair<std::string, std::string>> writes;
        std::set<std::string> keys;
        for (std::size_t i = 0; i < count; ++i) {
            if (!(input >> std::quoted(key) >> std::quoted(value)) ||
                !validIntentToken(key) || !validIntentToken(value) || !keys.insert(key).second)
                throw std::runtime_error("corrupt pending lifetime batch");
            writes.emplace_back(key, value);
        }
        if (input >> extra) throw std::runtime_error("corrupt pending lifetime batch");
        for (const auto& [k, v] : writes) replayIntent(cluster, k, v, {});
    } else {
        if (!(input >> std::quoted(key) >> std::quoted(value) >> expiration) ||
            (input >> extra) || !validIntentToken(key) || !validIntentToken(value))
            throw std::runtime_error("corrupt pending lifetime write");
        std::optional<Bytes> deadline;
        if (expiration != "never") {
            Bytes until = 0;
            if (!parseNumber(expiration, until) || until == 0)
                throw std::runtime_error("corrupt pending lifetime deadline");
            deadline = until;
        }
        replayIntent(cluster, key, value, deadline);
    }
    intent.clear();
}

void recoverLifetimeWrite(Cluster& cluster) {
    if (!shardIntentsInitialized) {
        for (std::size_t slot = 0; slot < maxLocalNodes; ++slot) {
            if (!fs::exists(shardIntentPath(slot))) continue;
            auto& intent = shardIntent(slot);
            intent.initialize();
            if (intent.pending && slot >= cluster.nodes.size())
                throw std::runtime_error("pending intent for absent shard");
        }
        shardIntentsInitialized = true;
    }
    if (!uncertainPrimary.empty()) throw std::runtime_error("primary recovery pending");
    recoverIntent(cluster, lifetimeIntent);
    for (auto& intent : shardIntents) if (intent) recoverIntent(cluster, *intent);
}

// Distinct cached non-growing keys can share one ordered stream per shard.
std::vector<std::string> routeWriteBatch(const std::vector<std::string>& lines, Cluster& cluster) {
    std::vector<std::string> replies(lines.size());
    struct Write { std::size_t index; int port; std::string key, value; };
    std::vector<Write> group;
    auto serial = [&](std::size_t i) {
        try { replies[i] = route(lines[i], cluster); }
        catch (const std::exception& e) { replies[i] = "ERR " + std::string(e.what()); }
    };
    auto fallback = [&] { for (auto& w : group) serial(w.index); };
    auto flush = [&] {
        if (group.empty()) return;
        if (group.size() == 1) { fallback(); group.clear(); return; }
        try {
            recoverMove(cluster);
            recoverLifetimeWrite(cluster);
            using Pipeline = std::pair<int, std::vector<std::string>>;
            std::map<int, std::vector<std::size_t>> byPort;
            for (std::size_t j = 0; j < group.size(); ++j) byPort[group[j].port].push_back(j);
            std::vector<Pipeline> probes;
            bool eligible = true;
            for (const auto& [port, positions] : byPort) {
                probes.push_back({port, {}});
                for (auto j : positions) probes.back().second.push_back("GET " + group[j].key);
                if (needsResync.count(port) || (cluster.replication && !mirrors.count(port))) eligible = false;
            }
            if (!eligible) { fallback(); group.clear(); return; }
            if (cluster.replication)
                for (const auto& [port, positions] : byPort) probes.push_back({mirrors.at(port), {"STATS"}});
            std::vector<bool> failed;
            auto old = nodePipelineBatch(probes, 1000, &failed);
            std::size_t p = 0;
            for (const auto& [port, positions] : byPort) {
                if (failed[p]) eligible = false;
                for (std::size_t k = 0; k < positions.size(); ++k) {
                    auto& w = group[positions[k]];
                    const auto& v = old[p][k];
                    if (v.empty() || v == "(nil)" || !validIntentToken(v) || w.value.size() > v.size() ||
                        cachedOwnerPort(cluster, w.key) != port || expiryIndex.deadline.count(w.key)) eligible = false;
                }
                if (cluster.replication && (failed[byPort.size() + p] ||
                        !parseStats(old[byPort.size() + p][0]))) eligible = false;
                ++p;
            }
            if (!eligible) { fallback(); group.clear(); return; }

            probes.clear();
            for (const auto& [port, positions] : byPort) {
                std::vector<std::pair<std::string, std::string>> values;
                probes.push_back({port, {}});
                for (auto j : positions) {
                    const auto& w = group[j];
                    values.emplace_back(w.key, w.value);
                    probes.back().second.push_back("SET " + w.key + " " + w.value);
                }
                shardIntent(shardSlot(port)).recordBatch(values);
            }
            for (const auto& [port, positions] : byPort) {
                uncertainPrimary.insert(port);
                if (cluster.replication) needsResync.insert(port);
            }
            auto primary = nodePipelineBatch(probes, 1000, &failed);
            struct MirrorWork { int port; std::vector<std::size_t> accepted; bool rejected; };
            std::vector<MirrorWork> copies;
            probes.clear();
            p = 0;
            for (const auto& [port, positions] : byPort) {
                bool unknown = failed[p] || std::any_of(primary[p].begin(), primary[p].end(),
                    [](const auto& result) { return result != "OK" && !result.starts_with("ERR"); });
                if (unknown) {
                    for (auto j : positions) replies[group[j].index] = "ERR primary outcome unknown; recovery pending";
                    ++p;
                    continue;
                }
                uncertainPrimary.erase(port);
                MirrorWork work{port, {}, false};
                for (std::size_t k = 0; k < positions.size(); ++k) {
                    auto j = positions[k];
                    auto& w = group[j];
                    if (primary[p][k] == "OK") work.accepted.push_back(j);
                    else { work.rejected = true; forgetOwner(w.key); replies[w.index] = primary[p][k]; }
                }
                if (cluster.replication && !work.accepted.empty()) {
                    probes.push_back({mirrors.at(port), {}});
                    for (auto j : work.accepted) probes.back().second.push_back("SET " + group[j].key + " " + group[j].value);
                    copies.push_back(std::move(work));
                } else {
                    shardIntent(shardSlot(port)).clear();
                    for (auto j : work.accepted) replies[group[j].index] = "OK";
                }
                ++p;
            }
            if (!probes.empty()) {
                auto mirrored = nodePipelineBatch(probes, 1000, &failed);
                for (std::size_t k = 0; k < copies.size(); ++k) {
                    auto& work = copies[k];
                    const bool complete = !failed[k] && std::all_of(mirrored[k].begin(), mirrored[k].end(),
                        [](const auto& result) { return result == "OK"; });
                    shardIntent(shardSlot(work.port)).clear();
                    if (complete && !work.rejected) needsResync.erase(work.port);
                    for (auto j : work.accepted) {
                        auto& w = group[j];
                        if (!complete) forgetOwner(w.key);
                        replies[w.index] = complete ? "OK" : "ERR replication failed; primary may have committed write";
                    }
                }
            }
        } catch (const std::exception& e) {
            // Never retry after a batch intent may have been published.
            for (auto& w : group) if (replies[w.index].empty()) replies[w.index] = "ERR " + std::string(e.what());
        }
        group.clear();
    };
    for (std::size_t i = 0; i < lines.size(); ++i) {
        std::istringstream in(lines[i]);
        std::string op, key, value, extra;
        in >> op;
        for (char& c : op) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        int port = 0;
        if (op == "SET" && (in >> key >> value) && !(in >> extra) && value.size() <= 4096 &&
            !lifetimePolicy.seconds && !expiryIndex.deadline.count(key)) port = cachedOwnerPort(cluster, key);
        if (!port) { flush(); serial(i); continue; }
        std::set<int> ports;
        for (const auto& w : group) ports.insert(w.port);
        if (group.size() >= readBatchLimit || (!ports.count(port) && ports.size() >= readBatchLimit / 2) ||
            std::any_of(group.begin(), group.end(), [&](const Write& w) { return w.key == key; })) flush();
        if (cachedOwnerPort(cluster, key) != port) { serial(i); continue; }
        group.push_back({i, port, std::move(key), std::move(value)});
    }
    flush();
    return replies;
}

} // namespace fastkv::cluster
