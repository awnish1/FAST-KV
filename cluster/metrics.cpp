#include "internal.hpp"

namespace fastkv::cluster {
using namespace std::chrono_literals;

std::int64_t RouterMetrics::second() {
    return std::chrono::duration_cast<std::chrono::seconds>(
        Clock::now().time_since_epoch()).count();
}

bool RouterMetrics::monitorOnly(const std::string& op) {
    return op == "METRICS" || op == "TTLDEFAULT" || op == "PING" || op == "COUNT" ||
           op == "CLUSTER" || op == "OSSTATS" || op == "ALLOCSTATS";
}

void RouterMetrics::record(const std::string& request, const std::string& reply, Clock::duration latency) {
    std::istringstream in(request);
    std::string op;
    in >> op;
    for (char& ch : op) ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
    if (monitorOnly(op)) return;
    Bytes elapsedUs = static_cast<Bytes>(std::max<std::int64_t>(0,
        std::chrono::duration_cast<std::chrono::microseconds>(latency).count()));
    const bool error = reply.rfind("ERR", 0) == 0;
    ++requests_;
    if (error) ++errors_; else ++successes_;
    totalLatencyUs_ += elapsedUs;
    if (op == "GET") { ++gets_; getLatencyUs_ += elapsedUs; }
    if (op == "SET") { ++sets_; setLatencyUs_ += elapsedUs; }
    std::size_t bin = 0;
    while (bin < latencyBoundsUs_.size() && elapsedUs > latencyBoundsUs_[bin]) ++bin;
    ++histogram_[bin];
    const auto now = second();
    auto& bucket = window_[static_cast<std::size_t>(now % window_.size())];
    if (bucket.second != now) bucket = {now, 0, 0};
    ++bucket.count;
    if (error) ++bucket.errors;
}

std::string RouterMetrics::snapshot() const {
    Bytes recent = 0, recentErrors = 0;
    const auto now = second();
    for (const auto& bucket : window_) {
        if (bucket.second <= now && now - bucket.second < 10) {
            recent += bucket.count;
            recentErrors += bucket.errors;
        }
    }
    auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
        Clock::now() - started_).count();
    // Exact ten-second moving window when established; short uptime uses
    // its elapsed duration (at least one second to avoid rate spikes).
    const double seconds = std::min(10.0, std::max(1.0, elapsedMs / 1000.0));
    Bytes p95Bound = 0;
    if (requests_) {
        const Bytes rank = (requests_ * 95 + 99) / 100;
        Bytes observed = 0;
        for (std::size_t i = 0; i < histogram_.size(); ++i) {
            observed += histogram_[i];
            if (observed >= rank) {
                p95Bound = i == latencyBoundsUs_.size() ? 0 : latencyBoundsUs_[i];
                break;
            }
        }
    }
    std::ostringstream result;
    result << std::fixed << std::setprecision(2)
           << "uptime_s=" << elapsedMs / 1000
           << " requests_total=" << requests_
           << " requests_ok=" << successes_
           << " requests_err=" << errors_
           << " rps_10s=" << recent / seconds
           << " recent_requests=" << recent
           << " recent_errors=" << recentErrors
           << " error_rate_10s_pct=" << (recent ? 100.0 * recentErrors / recent : 0.0)
           << " avg_us=" << (requests_ ? static_cast<double>(totalLatencyUs_) / requests_ : 0.0)
           << " p95_us_le=" << p95Bound
           << " get_count=" << gets_
           << " get_avg_us=" << (gets_ ? static_cast<double>(getLatencyUs_) / gets_ : 0.0)
           << " set_count=" << sets_
           << " set_avg_us=" << (sets_ ? static_cast<double>(setLatencyUs_) / sets_ : 0.0);
    return result.str();
}

} // namespace fastkv::cluster
