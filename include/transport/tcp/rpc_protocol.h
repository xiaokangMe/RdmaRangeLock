#pragma once

#include <cstddef>
#include <cstdint>

namespace rrl::transport::tcp {

constexpr std::uint32_t kMagic = 0x52524c31U;
constexpr std::uint16_t kVersion = 1;
constexpr std::size_t kMaxOperations = 256;

#pragma pack(push, 1)
struct RequestHeader {
    std::uint32_t magic;
    std::uint16_t version;
    std::uint16_t operations;
    std::uint64_t transaction;
};
struct WireOperation {
    std::uint8_t kind;
    std::uint8_t reserved[7];
    std::uint64_t key;
    std::uint64_t end_key;
    std::uint64_t value;
};
struct Response {
    std::uint32_t magic;
    std::uint32_t status;
    std::uint64_t committed;
    std::uint64_t aborted;
    std::uint64_t operations;
    std::uint64_t lock_acquires;
    std::uint64_t lock_conflicts;
    std::uint64_t checksum;
};
#pragma pack(pop)

std::uint64_t to_network64(std::uint64_t value);
std::uint64_t from_network64(std::uint64_t value);
bool transfer(int fd, void* data, std::size_t size, bool sending);

}  // namespace rrl::transport::tcp
