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

// One outstanding router write at a time. The intent is written before SET and
// contains an absolute deadline; retrying it after a manager crash cannot
// accidentally reset a finite TTL. Not a replacement for fsync-based WAL or
// multi-process transactional storage.
struct LifetimeIntent {
    const fs::path path = fs::path("cluster-data") / "lifetime.intent";
    const fs::path legacy = fs::path("cluster-data") / "pending_lifetime_write";
    FD file{-1};
    bool initialized = false;
    bool pending = false;
    bool legacyPending = false;

    void initialize() {
        if (initialized) return;
        legacyPending = fs::exists(legacy);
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

void recoverLifetimeWrite(Cluster& cluster) {
    auto entry = lifetimeIntent.readPending();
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
        lifetimeIntent.clear();
        return;
    }
    int owner = findOwner(cluster, key);
    std::optional<std::string> oldValue;
    if (owner) oldValue = nodeRequest(owner, "GET " + key);
    auto reply = placeValue(key, value, owner, oldValue, cluster);
    if (reply != "OK") throw std::runtime_error("pending lifetime recovery failed: " + reply);
    if (deadline) expiryIndex.set(key, *deadline); else expiryIndex.clear(key);
    lifetimeIntent.clear();
}

} // namespace fastkv::cluster
