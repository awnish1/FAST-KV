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

// Each reusable intent covers at most one outstanding router write. It is written before SET and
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
        initialize();
        if (pending || legacyPending) throw std::runtime_error("unresolved lifetime intent");
        std::ostringstream out;
        out << std::quoted(key) << ' ' << std::quoted(value) << ' '
            << (deadline ? std::to_string(*deadline) : "never") << '\n';
        if (!out) throw std::runtime_error("cannot encode lifetime intent");
        const auto entry = out.str();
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
    int owner = findOwner(cluster, key);
    std::optional<std::string> oldValue;
    if (owner) oldValue = nodeRequest(owner, "GET " + key);
    lifetimeIntent.record(key, value, deadline);
    auto result = placeValue(key, value, owner, oldValue, cluster);
    if (result != "OK") { lifetimeIntent.clear(); return result; }
    if (deadline) expiryIndex.set(key, *deadline);
    else expiryIndex.clear(key);
    if (deadline && *deadline <= unixMillis()) expireOne(cluster, key);
    lifetimeIntent.clear();
    return "OK";
}

static void recoverIntent(Cluster& cluster, LifetimeIntent& intent) {
    auto entry = intent.readPending();
    if (!entry) return;
    std::istringstream input(*entry);
    std::string key, value, expiration, extra;
    if (!(input >> std::quoted(key) >> std::quoted(value) >> expiration) ||
        (input >> extra) || key.empty() || value.empty() ||
        key.find_first_of(" \t\r\n") != std::string::npos ||
        value.find_first_of(" \t\r\n") != std::string::npos)
        throw std::runtime_error("corrupt pending lifetime write");
    std::optional<Bytes> deadline;
    if (expiration != "never") {
        Bytes until = 0;
        if (!parseNumber(expiration, until) || until == 0)
            throw std::runtime_error("corrupt pending lifetime deadline");
        deadline = until;
    }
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
        intent.clear();
        return;
    }
    int owner = findOwner(cluster, key);
    std::optional<std::string> oldValue;
    if (owner) oldValue = nodeRequest(owner, "GET " + key);
    auto reply = placeValue(key, value, owner, oldValue, cluster);
    if (reply != "OK") throw std::runtime_error("pending lifetime recovery failed: " + reply);
    if (deadline) expiryIndex.set(key, *deadline); else expiryIndex.clear(key);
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

// A batch contains at most one non-growing update per logical shard. No TTL,
// placement, migration, INCR or same-shard mutation can interleave with it.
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
            std::vector<std::pair<int, std::string>> probes;
            for (auto& w : group) probes.emplace_back(w.port, "GET " + w.key);
            std::vector<bool> failed;
            auto old = nodeRequestBatch(probes, 1000, &failed);
            bool eligible = true;
            for (std::size_t j = 0; j < group.size(); ++j) {
                auto& w = group[j];
                if (failed[j] || old[j] == "(nil)" || w.value.size() > old[j].size() ||
                    cachedOwnerPort(cluster, w.key) != w.port || expiryIndex.deadline.count(w.key) ||
                    needsResync.count(w.port)) eligible = false;
            }
            probes.clear();
            if (eligible) {
                for (auto& w : group) {
                    probes.emplace_back(w.port, "STATS");
                    if (cluster.replication) probes.emplace_back(mirrors.at(w.port), "STATS");
                }
                auto health = nodeRequestBatch(probes, 500);
                for (auto& reply : health) if (!parseStats(reply)) eligible = false;
            }
            if (!eligible) { fallback(); group.clear(); return; }

            // Publish each independent intent before dispatching any mutation.
            for (auto& w : group) shardIntent(shardSlot(w.port)).record(w.key, w.value, {});
            probes.clear();
            for (auto& w : group) probes.emplace_back(w.port, "SET " + w.key + " " + w.value);
            // Mark the whole set conservatively before sending. An exception at
            // any later point cannot permit promotion of an unconfirmed copy.
            for (auto& w : group) {
                uncertainPrimary.insert(w.port);
                if (cluster.replication) needsResync.insert(w.port);
            }
            auto primary = nodeRequestBatch(probes, 1000, &failed);
            std::vector<std::size_t> mirrorPositions;
            probes.clear();
            for (std::size_t j = 0; j < group.size(); ++j) {
                auto& w = group[j];
                if (failed[j] || (primary[j] != "OK" && !primary[j].starts_with("ERR"))) {
                    replies[w.index] = "ERR primary outcome unknown; recovery pending";
                    continue;
                }
                uncertainPrimary.erase(w.port);
                if (primary[j] == "OK" && cluster.replication) {
                    mirrorPositions.push_back(j);
                    probes.emplace_back(mirrors.at(w.port), "SET " + w.key + " " + w.value);
                } else {
                    shardIntent(shardSlot(w.port)).clear();
                    replies[w.index] = std::move(primary[j]);
                    if (replies[w.index] != "OK") forgetOwner(w.key);
                }
            }
            if (!probes.empty()) {
                auto copies = nodeRequestBatch(probes, 1000, &failed);
                for (std::size_t k = 0; k < copies.size(); ++k) {
                    auto& w = group[mirrorPositions[k]];
                    const bool mirrored = !failed[k] && copies[k] == "OK";
                    shardIntent(shardSlot(w.port)).clear();
                    if (mirrored) {
                        needsResync.erase(w.port);
                        replies[w.index] = "OK";
                    } else {
                        forgetOwner(w.key);
                        replies[w.index] = "ERR replication failed; primary may have committed write";
                    }
                }
            }
        } catch (const std::exception& e) {
            // No serial retry after publishing intents or sending mutations.
            for (auto& w : group) if (replies[w.index].empty())
                replies[w.index] = "ERR " + std::string(e.what());
        }
        group.clear();
    };
    for (std::size_t i = 0; i < lines.size(); ++i) {
        std::istringstream in(lines[i]);
        std::string op, key, value, extra;
        in >> op;
        for (char& c : op) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        int port = 0;
        if (op == "SET" && (in >> key >> value) && !(in >> extra) &&
            !lifetimePolicy.seconds && !expiryIndex.deadline.count(key))
            port = cachedOwnerPort(cluster, key);
        if (!port) { flush(); serial(i); continue; }
        if (group.size() >= readBatchLimit / 2 || std::any_of(group.begin(), group.end(),
                [port](const Write& w) { return w.port == port; })) flush();
        // A flush may migrate the current key during serialized fallback.
        if (cachedOwnerPort(cluster, key) != port) { serial(i); continue; }
        group.push_back({i, port, std::move(key), std::move(value)});
    }
    flush();
    return replies;
}

} // namespace fastkv::cluster
