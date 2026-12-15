#include "internal.hpp"

namespace fastkv::cluster {
using namespace std::chrono_literals;

volatile std::sig_atomic_t stopping = 0;
void requestStop(int) { stopping = 1; }

bool parseNumber(std::string_view text, Bytes& n) {
    const char* end = text.data() + text.size();
    auto result = std::from_chars(text.data(), end, n);
    return result.ec == std::errc{} && result.ptr == end;
}

sockaddr_in addressFor(int port) {
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    return address;
}

void makeNonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL);
    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0)
        throw std::runtime_error("cannot configure socket");
}

} // namespace fastkv::cluster
