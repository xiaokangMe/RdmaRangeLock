#pragma once
#include "citron/citron_lock_manager.h"

namespace citron {
// Local one-operation YCSB-E only. All workers share the same lock tree.
class Stream final : public rrl::IRangeLockManager, public rrl::ILockBackendLifecycle {
    struct Impl;
    std::unique_ptr<Impl> impl;
public:
    explicit Stream(const LockManagerConfig&, unsigned address_height=11);
    unsigned current_height() const;
    unsigned key_shift() const;
    ~Stream() override;
    void prepare_lock_thread(std::size_t) override;
    rrl::RC lock(rrl::txnid_t,rrl::LockMode,const rrl::KeyRangeEnt&,rrl::LockKind,
                 std::vector<rrl::txnid_t>*) override;
    rrl::RC unlock(rrl::txnid_t,const rrl::KeyRangeEnt&,rrl::LockKind) override;
    rrl::RC unlock_all(rrl::txnid_t) override;
    std::size_t get_lock_count(rrl::txnid_t=0) const override;
    CitronLockManager::Diagnostics diagnostics() const;
    void reset_diagnostics();
};
}
