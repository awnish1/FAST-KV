#pragma once

#include <algorithm>
#include <array>
#include <cmath>
#include <iomanip>
#include <cctype>
#include <cstdlib>
#include <map>
#include <set>
#include <memory>
#include <poll.h>
#include <sstream>
#include <vector>
#include <arpa/inet.h>
#include <fcntl.h>
#include <fstream>
#include <limits>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <sys/resource.h>
#if defined(__APPLE__)
#include <libproc.h>
#endif
#include <unistd.h>

#include <cerrno>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <iostream>
#include <iterator>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>

namespace fastkv::cluster {
using Bytes = std::uint64_t;
namespace fs = std::filesystem;
extern volatile std::sig_atomic_t stopping;
void requestStop(int);
bool parseNumber(std::string_view text, Bytes& n);
inline constexpr int firstPort = 6381;
inline constexpr unsigned maxLocalNodes = 32;
inline constexpr int firstReplicaPort = 7381;
inline constexpr int routerPort = 7001;
inline constexpr std::size_t maxLine = 1024 * 1024;
struct OSConfig {
    std::optional<Bytes> nofileLimit;
    std::optional<Bytes> memoryLimit;
    fs::path cgroupParent;
};
extern OSConfig osConfig;
OSConfig readOSConfig();
#if defined(__linux__)
void prepareCgroup(int port);
#endif
void applyChildOSControls(int port);
std::string osReport(int port, pid_t pid, std::string_view role);
struct FD {
    int value;
    explicit FD(int fd) : value(fd) {}
    ~FD() { if (value >= 0) close(value); }
    FD(const FD&) = delete;
    FD& operator=(const FD&) = delete;
};
sockaddr_in addressFor(int port);
void makeNonblocking(int fd);
struct Stats { Bytes used, max; };
std::optional<Stats> parseStats(std::string_view line);
std::optional<Stats> stats(int port);
struct Node {
    int port;
    pid_t pid = -1;
    unsigned restartFailures = 0;
    unsigned totalRestarts = 0;
    std::chrono::steady_clock::time_point startedAt{};
    std::chrono::steady_clock::time_point retryAfter{};
    std::chrono::steady_clock::time_point nextHealthCheck{};
    bool alive();
    void terminate();
    ~Node();
};
void start(Node& node, const fs::path& binary, const fs::path& dir, Bytes capacity);
fs::path nodeDir(int port);
void saveActivePort(unsigned slot, int port);
int loadActivePort(unsigned slot);
void saveCapacity(const fs::path& file, Bytes bytes);
Bytes savedCapacity(const fs::path& file);
std::string nodeRequestRaw(int port, std::string request);
inline constexpr std::size_t readBatchLimit = 8;
std::vector<std::string> nodeRequestBatch(const std::vector<std::pair<int, std::string>>& requests, int timeoutMs = 1000, std::vector<bool>* transportFailures = nullptr);
// Each pipeline uses one ordered stream; a transport failure invalidates the entire stream.
std::vector<std::vector<std::string>> nodePipelineBatch(const std::vector<std::pair<int, std::vector<std::string>>>& requests, int timeoutMs, std::vector<bool>* transportFailures);
extern std::map<int, int> mirrors;
extern std::set<int> needsResync;
extern std::set<int> uncertainPrimary;
void seedStandby(int fromPort, int toPort);
std::string nodeRequest(int port, std::string request);
struct OwnerWrite {
    std::optional<Stats> capacity;
    std::optional<std::string> reply;
};
OwnerWrite tryOwnerWrite(int port, const std::string& key, const std::string& value, Bytes oldSize);
struct Cluster {
    fs::path binary;
    Bytes capacity;
    unsigned limit;
    std::vector<std::unique_ptr<Node>> nodes;
    bool replication = false;
    std::vector<std::unique_ptr<Node>> replicas;
    std::vector<unsigned> promotions;
    bool active(int port) const;
    int currentPort(int port) const;
    int launch();
    void restore();
    void restart(Node& node);
    void supervise();
};
int resizeLocal(std::string_view portText, std::string_view sizeText);
bool existsOn(int port, const std::string& key);
void recoverMove(const Cluster& cluster);
std::string moveKey(const std::string& key, int source, int dest,
                    const std::optional<std::string>& update = {});
int findOwner(const Cluster& cluster, const std::string& key);
std::optional<std::string> readCachedOwner(const Cluster& cluster, const std::string& key);
void forgetOwner(const std::string& key);
int cachedOwnerPort(const Cluster& cluster, const std::string& key);
std::string placeValue(const std::string& key, const std::string& value,
                       int owner, const std::optional<std::string>& previous, Cluster& cluster);
Bytes unixMillis();
struct ExpiryIndex {
    std::map<std::string, Bytes> deadline;
    const fs::path path = fs::path("cluster-data") / "expirations.meta";
    void load();
    void replace(std::map<std::string, Bytes> next);
    void set(const std::string& key, Bytes until);
    bool clear(const std::string& key);
};
extern ExpiryIndex expiryIndex;
struct LifetimePolicy {
    const fs::path path = fs::path("cluster-data") / "default_ttl.meta";
    std::optional<Bytes> seconds;
    void load();
    void save(std::optional<Bytes> next);
};
extern LifetimePolicy lifetimePolicy;
void expireOne(Cluster& cluster, const std::string& key);
void sweepExpired(Cluster& cluster);
std::string writeWithLifetime(Cluster& cluster, const std::string& key,
                              const std::string& value, std::optional<Bytes> deadline);
void recoverLifetimeWrite(Cluster& cluster);
std::string route(const std::string& line, Cluster& cluster);
std::vector<std::string> routeWriteBatch(const std::vector<std::string>& lines, Cluster& cluster);
std::vector<std::string> routeReadBatch(const std::vector<std::string>& lines, Cluster& cluster);
class RouterMetrics {
    using Clock = std::chrono::steady_clock;
    struct Window { std::int64_t second = -1; Bytes count = 0, errors = 0; };
    std::array<Window, 10> window_{};
    static constexpr std::array<Bytes, 13> latencyBoundsUs_{100, 250, 500, 1000,
        2500, 5000, 10000, 25000, 50000, 100000, 250000, 500000, 1000000};
    std::array<Bytes, latencyBoundsUs_.size() + 1> histogram_{};
    Clock::time_point started_ = Clock::now();
    Bytes requests_ = 0, successes_ = 0, errors_ = 0, totalLatencyUs_ = 0;
    Bytes gets_ = 0, sets_ = 0, getLatencyUs_ = 0, setLatencyUs_ = 0;

    static std::int64_t second();
    static bool monitorOnly(const std::string& op);
public:
    void record(const std::string& request, const std::string& reply, Clock::duration latency);
    std::string snapshot() const;
};
struct Client { std::string input, output; std::size_t sent = 0; bool closing = false; };
class Router {
    FD listener{socket(AF_INET, SOCK_STREAM, 0)};
    std::map<int, Client> clients;
    RouterMetrics metrics;
    std::size_t clientLimit = 1024;
    int lastServed = -1;
    std::chrono::steady_clock::time_point acceptRetry{};
public:
    Router();
    ~Router();
    void tick(Cluster& cluster);
};
} // namespace fastkv::cluster
