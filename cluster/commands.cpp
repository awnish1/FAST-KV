#include "internal.hpp"

namespace fastkv::cluster {
using namespace std::chrono_literals;

// SCAN uses hex cursors so it is safe with the current line-delimited wire protocol.
std::string scanHex(const std::string& value) {
    static constexpr char chars[] = "0123456789abcdef";
    std::string result;
    result.reserve(value.size()*2);
    for (unsigned char c : value) { result+=chars[c>>4]; result+=chars[c&15]; }
    return result;
}
bool unscanHex(std::string_view encoded, std::string& output) {
    if (encoded == "-") return true;
    if (encoded.empty() || encoded.size()%2 || encoded.size()>240) return false;
    auto digit=[](char c)->int {
        if (c>='0' && c<='9') return c-'0';
        if (c>='a' && c<='f') return c-'a'+10;
        if (c>='A' && c<='F') return c-'A'+10;
        return -1;
    };
    for (std::size_t i=0;i<encoded.size();i+=2) {
        int h=digit(encoded[i]), l=digit(encoded[i+1]);
        if (h<0 || l<0) return false;
        output+=static_cast<char>((h<<4)|l);
    }
    return true;
}

std::string route(const std::string& line, Cluster& cluster) {
    std::istringstream in(line);
    std::string op, key, value, extra;
    in >> op;
    for (char& c : op) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
    recoverMove(cluster); // Reconcile any interrupted operation before serving another request.
    recoverLifetimeWrite(cluster);
    if (op == "TTLDEFAULT") {
        std::string action, requested;
        if (!(in >> action)) return "ERR usage: TTLDEFAULT GET|SET [never|seconds]";
        for (char& c : action) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        if (action == "GET" && !(in >> extra))
            return lifetimePolicy.seconds ? std::to_string(*lifetimePolicy.seconds) : "never";
        if (action == "SET" && (in >> requested) && !(in >> extra)) {
            if (requested == "never") { lifetimePolicy.save({}); return "OK"; }
            Bytes seconds=0;
            if (!parseNumber(requested, seconds) || seconds==0 || seconds>3153600000ULL)
                return "ERR default TTL must be never or 1..3153600000 seconds";
            lifetimePolicy.save(seconds);
            return "OK";
        }
        return "ERR usage: TTLDEFAULT GET|SET [never|seconds]";
    }
    if (op == "SCAN") {
        std::string cursorHex, countText, prefixHex, cursor, prefix;
        Bytes limit=0;
        if (!(in >> cursorHex >> countText >> prefixHex) || (in >> extra) ||
            !parseNumber(countText,limit) || limit<1 || limit>50 ||
            !unscanHex(cursorHex,cursor) || !unscanHex(prefixHex,prefix))
            return "ERR usage: SCAN <cursor-hex|-> <count:1..50> <prefix-hex|->";
        // Each node supplies up to count+1 candidates after the same cursor.
        // A global sorted merge gives stable cursor progress while the keyset is unchanged.
        std::set<std::string> candidates;
        for (const auto& node : cluster.nodes) {
            auto answer = nodeRequest(node->port, "SCAN " + cursorHex + " " +
                std::to_string(limit+1) + " " + prefixHex);
            std::istringstream words(answer);
            std::string header, item;
            if (!(words >> header) || !header.starts_with("keys="))
                return "ERR node scan failed: " + answer.substr(0,100);
            Bytes reported=0;
            if (!parseNumber(std::string_view(header).substr(5),reported) || reported>limit+1)
                return "ERR invalid node scan count";
            Bytes received=0;
            while (words >> item) {
                if (!item.starts_with("key=")) return "ERR invalid node scan item";
                std::string decoded;
                if (!unscanHex(std::string_view(item).substr(4),decoded))
                    return "ERR invalid node scan encoding";
                candidates.insert(std::move(decoded));
                ++received;
            }
            if (received!=reported) return "ERR truncated node scan";
        }
        // Expired keys are never returned, even if lazy expiry has not swept them.
        std::string result, last;
        Bytes returned=0, inspected=0;
        bool hasMore=false;
        for (const auto& candidate : candidates) {
            // Advance over expired candidates too, so a page of expired keys
            // never hides live keys that occur later in the ordered index.
            if (inspected==limit) { hasMore=true; break; }
            ++inspected;
            last=candidate;
            auto expiry=expiryIndex.deadline.find(candidate);
            if (expiry!=expiryIndex.deadline.end() && expiry->second<=unixMillis()) {
                expireOne(cluster,candidate);
                continue;
            }
            result += " key=" + scanHex(candidate);
            ++returned;
        }
        return "next=" + (hasMore ? scanHex(last) : std::string("-")) +
               " count=" + std::to_string(returned) + result;
    }
    if (op == "EXPIRE" || op == "TTL" || op == "PERSIST") {
        std::string amount;
        if (!(in >> key) || (op == "EXPIRE" && !(in >> amount)) || (in >> extra))
            return "ERR invalid arguments";
        if (op == "EXPIRE") {
            Bytes seconds = 0;
            if (!parseNumber(amount, seconds) || seconds > 3153600000ULL)
                return "ERR expiration must be 0..3153600000 seconds";
            expireOne(cluster, key);
            if (!findOwner(cluster, key)) { expiryIndex.clear(key); return "0"; }
            Bytes now = unixMillis();
            if (seconds > (std::numeric_limits<Bytes>::max() - now) / 1000)
                return "ERR expiration overflow";
            expiryIndex.set(key, now + seconds * 1000);
            expireOne(cluster, key); // EXPIRE key 0 deletes immediately.
            return "1";
        }
        expireOne(cluster, key);
        if (!findOwner(cluster, key)) { expiryIndex.clear(key); return op == "TTL" ? "-2" : "0"; }
        if (op == "PERSIST") return expiryIndex.clear(key) ? "1" : "0";
        auto it = expiryIndex.deadline.find(key);
        if (it == expiryIndex.deadline.end()) return "-1";
        Bytes now = unixMillis();
        if (it->second <= now) { expireOne(cluster, key); return "-2"; }
        return std::to_string((it->second - now) / 1000);
    }
    if (op == "MOVE") {
        std::string port;
        Bytes number;
        if (!(in >> key >> port) || (in >> extra) || !parseNumber(port, number) ||
            number > 65535 || !cluster.active(static_cast<int>(number)))
            return "ERR MOVE requires a key and an active destination port";
        int owner = findOwner(cluster, key);
        if (!owner) return "ERR key missing";
        if (static_cast<int>(number) == owner) return "OK";
        return moveKey(key, owner, static_cast<int>(number));
    }
    if (op == "CLUSTER" && (in >> key) && key == "STATUS" && !(in >> extra)) {
        std::string reply = "nodes=" + std::to_string(cluster.nodes.size()) +
                            " max_nodes=" + std::to_string(cluster.limit);
        for (std::size_t i = 0; i < cluster.nodes.size(); ++i) {
            const auto& node = cluster.nodes[i];
            auto st = stats(node->port);
            reply += " port=" + std::to_string(node->port) + " ";
            reply += st ? std::to_string(st->used) + "/" + std::to_string(st->max) : "unavailable";
            reply += " pid=" + std::to_string(node->pid) +
                     " restarts=" + std::to_string(node->totalRestarts);
            if (cluster.replication) {
                const auto& standby = cluster.replicas[i];
                auto replicaStats = stats(standby->port);
                reply += " replica=" + std::to_string(standby->port) +
                         " replica_pid=" + std::to_string(standby->pid) +
                         " replica_state=" +
                         (replicaStats && !needsResync.count(node->port) ? "ready" : "degraded") +
                         " replica_usage=" +
                         (replicaStats ? std::to_string(replicaStats->used) + "/" +
                                         std::to_string(replicaStats->max) : "unavailable") +
                         " promotions=" + std::to_string(cluster.promotions[i]);
            }
        }
        return reply;
    }
    // Owner-facing allocator telemetry, aggregated across active nodes and replicas.
    if (op == "ALLOCSTATS" && !(in >> extra)) {
        std::string reply;
        for (std::size_t i = 0; i < cluster.nodes.size(); ++i) {
            const auto& node = cluster.nodes[i];
            if (!reply.empty()) reply += " | ";
            reply += "node=" + std::to_string(node->port) + " " +
                     nodeRequest(node->port, "ALLOCSTATS");
            if (cluster.replication) {
                const auto& standby = cluster.replicas[i];
                reply += " | replica=" + std::to_string(standby->port) + " " +
                         nodeRequest(standby->port, "ALLOCSTATS");
            }
        }
        return reply;
    }
    if (op == "OSSTATS" && !(in >> extra)) {
        std::string reply;
        for (std::size_t i = 0; i < cluster.nodes.size(); ++i) {
            if (!reply.empty()) reply += " | ";
            reply += osReport(cluster.nodes[i]->port, cluster.nodes[i]->pid, "node");
            if (cluster.replication) {
                reply += " | " + osReport(cluster.replicas[i]->port,
                                           cluster.replicas[i]->pid, "replica");
            }
        }
        return reply;
    }
    if (op == "COUNT") sweepExpired(cluster);
    if (op == "PING" && !(in >> extra)) return "PONG";
    if (op == "COUNT" && !(in >> extra)) {
        Bytes sum = 0;
        for (const auto& node : cluster.nodes) {
            Bytes n;
            if (!parseNumber(nodeRequest(node->port, "COUNT"), n)) return "ERR invalid COUNT";
            sum += n;
        }
        return std::to_string(sum);
    }
    if (op == "SET") {
        std::string mode, amount;
        if (!(in >> key >> value)) return "ERR usage: SET key value [EX seconds|PERSIST|KEEPTTL]";
        if ((in >> mode)) {
            for (char& ch : mode) ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
            if (mode == "EX") {
                if (!(in >> amount) || (in >> extra)) return "ERR usage: SET key value EX seconds";
            } else if (mode != "PERSIST" && mode != "KEEPTTL")
                return "ERR SET lifetime must be EX seconds, PERSIST or KEEPTTL";
            else if (in >> extra) return "ERR unexpected arguments to SET";
        }
        std::optional<Bytes> seconds = lifetimePolicy.seconds;
        if (mode == "EX") {
            Bytes parsed=0;
            if (!parseNumber(amount, parsed) || parsed > 3153600000ULL)
                return "ERR expiration must be 0..3153600000 seconds";
            seconds=parsed;
        }
        if (mode == "PERSIST") seconds.reset();
        expireOne(cluster, key);
        if (mode == "KEEPTTL") {
            auto old = expiryIndex.deadline.find(key);
            if (old != expiryIndex.deadline.end() && findOwner(cluster, key))
                return writeWithLifetime(cluster, key, value, old->second);
            // A new key without an existing deadline inherits the default TTL.
        }
        std::optional<Bytes> deadline;
        if (seconds) {
            auto now=unixMillis();
            if (*seconds > (std::numeric_limits<Bytes>::max()-now)/1000)
                return "ERR expiration overflow";
            deadline=now+*seconds*1000;
        }
        return writeWithLifetime(cluster, key, value, deadline);
    }
    if (op != "GET" && op != "DEL" && op != "INCR" &&
        op != "EXISTS" && op != "WHERE") return "ERR unknown or unsupported command";
    if (!(in >> key) || (in >> extra))
        return "ERR invalid arguments";
    expireOne(cluster, key);
    if (op == "GET") {
        if (auto reply = readCachedOwner(cluster, key)) return *reply;
    }
    int owner = findOwner(cluster, key);
    if (op == "WHERE") return owner ? std::to_string(owner) : "(nil)";
    if (op == "SET" || op == "INCR") {
        std::optional<std::string> previous;
        if (owner) previous = nodeRequest(owner, "GET " + key);
        if (op == "INCR") {
            long long n = 0;
            if (previous) {
                const char* end = previous->data() + previous->size();
                auto parsed = std::from_chars(previous->data(), end, n);
                if (parsed.ec != std::errc{} || parsed.ptr != end)
                    return "ERR value is not an integer";
            }
            if (n == std::numeric_limits<long long>::max()) return "ERR integer overflow";
            value = std::to_string(n + 1);
        }
        std::optional<Bytes> deadline;
        if (owner) {
            auto it = expiryIndex.deadline.find(key);
            if (it != expiryIndex.deadline.end()) deadline = it->second;
        } else if (lifetimePolicy.seconds) {
            auto now = unixMillis();
            deadline = now + *lifetimePolicy.seconds * 1000;
        }
        auto status = writeWithLifetime(cluster, key, value, deadline);
        return status == "OK" ? value : status;
    }
    if (!owner) { expiryIndex.clear(key); return op == "GET" ? "(nil)" : "0"; }
    auto result = nodeRequest(owner, line);
    if (op == "DEL") {
        forgetOwner(key);
        if (result == "1") expiryIndex.clear(key);
    }
    return result;
}

// Overlap independent reads without allowing writes or supervision to interleave.
std::vector<std::string> routeReadBatch(const std::vector<std::string>& lines, Cluster& cluster) {
    std::vector<std::string> replies(lines.size());
    auto serial = [&](std::size_t i) {
        try { replies[i] = route(lines[i], cluster); }
        catch (const std::exception& e) { replies[i] = "ERR " + std::string(e.what()); }
    };
    if (lines.size() <= 1) {
        if (!lines.empty()) serial(0);
        return replies;
    }
    try {
        recoverMove(cluster);
        recoverLifetimeWrite(cluster);
    } catch (const std::exception& e) {
        for (auto& reply : replies) reply = "ERR " + std::string(e.what());
        return replies;
    }
    std::vector<std::pair<int, std::string>> requests;
    std::vector<std::pair<std::size_t, std::string>> positions;
    auto flush = [&] {
        if (requests.empty()) return;
        if (requests.size() == 1) serial(positions.front().first);
        else {
            auto results = nodeRequestBatch(requests);
            for (std::size_t j = 0; j < results.size(); ++j) {
                auto& [i, key] = positions[j];
                if (results[j] == "(nil)") {
                    forgetOwner(key);
                    serial(i);
                } else replies[i] = std::move(results[j]);
            }
        }
        requests.clear();
        positions.clear();
    };
    for (std::size_t i = 0; i < lines.size(); ++i) {
        std::istringstream in(lines[i]);
        std::string op, key, extra;
        in >> op;
        for (char& c : op) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        int port = 0;
        if (op == "GET" && (in >> key) && !(in >> extra) && !expiryIndex.deadline.count(key))
            port = cachedOwnerPort(cluster, key);
        if (!port) {
            flush();
            serial(i);
        } else {
            requests.emplace_back(port, "GET " + key);
            positions.emplace_back(i, std::move(key));
            if (requests.size() == readBatchLimit) flush();
        }
    }
    flush();
    return replies;
}

} // namespace fastkv::cluster
