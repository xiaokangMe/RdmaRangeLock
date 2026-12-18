#pragma once
#include "storage/index/rolex_rdma.h"
namespace rolex::onesided {
using remote::Seed; using remote::RemoteRolexConfig;
class RemoteRolexMemory {
public:
    RemoteRolexMemory(const RemoteRolexConfig&, const Seed&);
    ~RemoteRolexMemory();
    void* data();
    std::size_t bytes() const;
public:
    struct Impl;
private:
    std::unique_ptr<Impl> impl_;
};

class RolexRdmaIndex final : public rrl::BTreeIndex {
public:
    RolexRdmaIndex();
    ~RolexRdmaIndex() override;
    RolexRdmaIndex(const RolexRdmaIndex&) = delete;
    RolexRdmaIndex& operator=(const RolexRdmaIndex&) = delete;

    bool connect(const std::string&, std::uint16_t, std::size_t,
                 std::uint64_t expected_seed, std::uint64_t timeout_ms=10000);
    rrl::RC init(std::size_t order) override;
    rrl::RC insert(rrl::idx_key_t, void*) override;
    rrl::RC erase(rrl::idx_key_t) override;
    bool lookup(rrl::idx_key_t, void*&) const override;
    std::vector<rrl::KeyValue> scan_range(const rrl::KeyRangeEnt&) const override;
    void scan_count_into(rrl::idx_key_t, std::size_t, std::vector<rrl::KeyValue>&) const override;
    void scan_limited(const rrl::KeyRangeEnt&, std::size_t, std::vector<rrl::KeyValue>&) const;
    void scan_range_into(const rrl::KeyRangeEnt&, std::vector<rrl::KeyValue>&) const override;
    std::size_t size() const override;
    bool preloaded() const override { return true; }
    void prepare_thread(std::size_t, std::size_t) override;
    void finish_thread() noexcept override;
    void prepare_write_capacity(std::size_t) override;
    bool healthy() const override;
    rrl::RC apply_batch(const std::vector<rrl::IndexMutation>&) override;
    bool key_neighbors(rrl::idx_key_t, rrl::IndexKeyNeighbors&) const override;
    bool key_range_into(const rrl::KeyRangeEnt&, std::vector<rrl::idx_key_t>&) const override;
    bool validate() const;
    std::uint64_t rdma_operations() const;
    std::uint64_t read_bytes() const;
    std::uint64_t write_bytes() const;
public:
    struct Impl;
private:
    std::unique_ptr<Impl> impl_;
};

} // namespace rolex::onesided
