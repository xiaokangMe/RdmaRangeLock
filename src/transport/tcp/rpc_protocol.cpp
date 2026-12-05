#include "transport/tcp/rpc_protocol.h"

#include <cerrno>
#include <endian.h>
#include <sys/socket.h>

namespace rrl::transport::tcp {

std::uint64_t to_network64(std::uint64_t value) { return htobe64(value); }
std::uint64_t from_network64(std::uint64_t value) { return be64toh(value); }

bool transfer(int fd, void* data, std::size_t size, bool sending) {
    auto* bytes = static_cast<unsigned char*>(data);
    while (size != 0) {
        const auto n = sending ? ::send(fd, bytes, size, MSG_NOSIGNAL)
                               : ::recv(fd, bytes, size, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        bytes += n;
        size -= static_cast<std::size_t>(n);
    }
    return true;
}


}  // namespace rrl::transport::tcp
