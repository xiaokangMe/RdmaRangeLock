#pragma once

#include "common/scope_timer.h"
#include "concurrency_control/aries_kvl/aries_kvl.h"

#include <array>
#include <atomic>
#include <condition_variable>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <unordered_map>
#include <tuple>
#include <chrono>
#include <vector>

namespace rrl::aries::detail {

using Clock = std::chrono::steady_clock;

struct Name {
    // Each Index owns a separate lock manager, providing the index-ID namespace.
    enum Kind { Key, Record, Eof } kind{Key};
    std::uint64_t key{0};
    bool operator<(const Name& other) const {return std::tie(kind,key)<std::tie(other.kind,other.key);}
    bool operator==(const Name& other) const {return kind==other.kind && key==other.key;}
};
inline Name key_name(idx_key_t key) {return {Name::Key,key};}
inline Name eof_name() {return {Name::Eof,0};}
struct Holding {LockMode mode;Duration duration;};
struct Reply {Status status;std::optional<Holding> previous;};

// Online lock names; no trace, endpoint partition, interval scan or key universe.
// Transactions wait only in this manager, never with page latches held.
struct alignas(64) LockPartition {
    std::mutex mutex;
    std::condition_variable changed;
    struct NameHash {
        std::size_t operator()(const Name& name) const noexcept {
            return std::hash<std::uint64_t>{}(name.key) ^
                   (std::size_t(name.kind) * 0x9e3779b9U);
        }
    };
    std::unordered_map<Name,std::map<txnid_t,Holding>,NameHash> table;
    std::unordered_map<txnid_t,std::vector<Name>> owned;
    std::map<txnid_t,std::set<txnid_t>> waiting;
    std::atomic<std::uint64_t> hold_ns{0};
    std::atomic<std::uint64_t> finish_ns{0};
    struct Counts {
        std::atomic<std::size_t> live{0}, peak{0};
        void added() {
            const auto n=live.fetch_add(1,std::memory_order_relaxed)+1;
            auto previous=peak.load(std::memory_order_relaxed);
            while(previous<n && !peak.compare_exchange_weak(previous,n,std::memory_order_relaxed)) {}
        }
    };
    // Same wait-policy dimension as the generic lock manager, so ARIES/KVL can be
    // measured under no-wait / wait-die / wound-wait like every other protocol.
    WaitPolicy policy{WaitPolicy::WaitDie};
    std::set<txnid_t> wounded;
    std::atomic<std::uint64_t> wounds{0},wound_aborts{0};
    std::atomic<std::uint64_t> requests{0},instants{0},waits{0};
    bool cycle(txnid_t node,txnid_t target,std::set<txnid_t>& seen) {
        if(!seen.insert(node).second)return false;
        const auto found=waiting.find(node);
        if(found==waiting.end())return false;
        for(auto next:found->second)if(next==target || cycle(next,target,seen))return true;
        return false;
    }
    Reply request(Counts& counts,txnid_t txn,Name name,LockMode mode,Duration duration,bool conditional,Clock::time_point deadline) {
        ScopeNs lock_timer(hold_ns);
        ++requests;if(duration==Duration::Instant)++instants;
        std::unique_lock<std::mutex> guard(mutex);
        auto old=[&]()->std::optional<Holding> {
            const auto resource=table.find(name);if(resource==table.end())return {};
            const auto holder=resource->second.find(txn);if(holder==resource->second.end())return {};
            return holder->second;
        }();
        const auto result=old?lock_mode_join(old->mode,mode):mode;
        bool counted=false;
        for(;;) {
            if(wounded.erase(txn)) {waiting.erase(txn);return {Status::Deadlock,old};}
            std::set<txnid_t> blockers;
            const auto resource=table.find(name);
            if(resource!=table.end())for(const auto& h:resource->second)
                if(h.first!=txn && lock_modes_conflict(result,h.second.mode)) {
                    if(conditional)return {Status::NotFound,old};
                    if(policy==WaitPolicy::NoWait)return {Status::Deadlock,old};
                    blockers.insert(h.first);
                }
            if(blockers.empty()) {
                waiting.erase(txn);
                // Instant means compatibility test only, not grant then release.
                if(duration!=Duration::Instant) {
                    const auto keep=old && old->duration==Duration::Commit?Duration::Commit:duration;
                    auto entry=table.try_emplace(name);
                    if(entry.second)counts.added();
                    entry.first->second[txn]={result,keep};
                    if(!old)owned[txn].push_back(name);
                }
                return {Status::Ok,old};
            }
            if(conditional)return {Status::NotFound,old}; // internal "not immediately grantable"
            // Deadlock-free arbitration: smaller txn id = older transaction.
            if(policy==WaitPolicy::NoWait) return {Status::Deadlock,old};
            const bool older_than_all=txn<*blockers.begin();
            if(policy==WaitPolicy::WaitDie && !older_than_all) {++wound_aborts;return {Status::Deadlock,old};}
            if(policy==WaitPolicy::WoundWait) {
                if(!older_than_all) {++wound_aborts;return {Status::Deadlock,old};}
                for(const auto victim:blockers) wounded.insert(victim);
                ++wounds;changed.notify_all();
            }
            waiting[txn]=std::move(blockers);
            std::set<txnid_t> seen;
            if(cycle(txn,txn,seen)) {waiting.erase(txn);return {Status::Deadlock,old};}
            if(!counted){++waits;counted=true;}
            const auto remaining=deadline-Clock::now();
            if(remaining<=Clock::duration::zero()) {
                waiting.erase(txn);return {Status::Timeout,old};
            }
            // Use the portable realtime CV entry point (older TSan runtimes do
            // not intercept pthread_cond_clockwait). Steady time still decides
            // expiry; a realtime timeout or spurious wake rechecks the predicate.
            changed.wait_until(guard,std::chrono::system_clock::now()+remaining);
        }
    }
    void restore(Counts& counts,txnid_t txn,Name name,std::optional<Holding> prior) {
        std::lock_guard<std::mutex> guard(mutex);
        auto resource=table.find(name);
        if(prior) {
            auto entry=table.try_emplace(name);
            if(entry.second)counts.added();
            auto holder=entry.first->second.insert_or_assign(txn,*prior);
            if(holder.second)owned[txn].push_back(name);
        }
        else if(resource!=table.end()) {
            resource->second.erase(txn);if(resource->second.empty()){table.erase(resource);counts.live.fetch_sub(1,std::memory_order_relaxed);}
            auto own=owned.find(txn);if(own!=owned.end()) {auto& names=own->second;
                auto it=std::find(names.begin(),names.end(),name);
                if(it!=names.end()){*it=names.back();names.pop_back();}
                if(own->second.empty())owned.erase(own);}
        }
        if(!waiting.empty()) changed.notify_all();
    }
    void finish(Counts& counts,txnid_t txn) {
        ScopeNs release_timer(finish_ns);
        std::lock_guard<std::mutex> guard(mutex);
        const auto own=owned.find(txn);
        if(own!=owned.end()) {
            for(const auto& name:own->second) {
                auto resource=table.find(name);
                if(resource!=table.end()) {resource->second.erase(txn);if(resource->second.empty()){table.erase(resource);counts.live.fetch_sub(1,std::memory_order_relaxed);}}
            }
            owned.erase(own);
        }
        waiting.erase(txn);wounded.erase(txn);
        if(!waiting.empty()) changed.notify_all();
    }
    std::optional<LockMode> held(txnid_t txn,Name name) {
        std::lock_guard<std::mutex> guard(mutex);
        const auto resource=table.find(name);if(resource==table.end())return {};
        const auto holder=resource->second.find(txn);if(holder==resource->second.end())return {};
        return holder->second.mode;
    }
    bool is_wounded(txnid_t txn) {
        std::lock_guard<std::mutex> guard(mutex);
        return wounded.find(txn)!=wounded.end();
    }
};


class KvlLockManager {
public:
    static constexpr unsigned partition_count = 64;
    struct Metrics {
        std::uint64_t lock_ns{0}, release_ns{0}, requests{0}, instant_requests{0};
        std::uint64_t waits{0}, wounds{0}, wound_aborts{0};
        std::size_t live{0}, peak{0};
    };

    explicit KvlLockManager(WaitPolicy policy) {
        for (auto& partition : locks_) partition.policy = policy;
        policy_ = policy;
    }

    unsigned partition(Name name) const {
        if (policy_ == WaitPolicy::WoundWait) return 0;
        auto hash = std::uint64_t(LockPartition::NameHash{}(name));
        hash = (hash ^ (hash >> 30)) * 0xbf58476d1ce4e5b9ULL;
        return static_cast<unsigned>((hash ^ (hash >> 27)) % partition_count);
    }

    Reply request(std::uint64_t& mask, txnid_t txn, Name name, LockMode mode,
                  Duration duration, bool conditional, Clock::time_point deadline) {
        const auto id = partition(name);
        mask |= std::uint64_t{1} << id;
        return locks_[id].request(counts_, txn, name, mode, duration, conditional, deadline);
    }

    void finish(std::uint64_t& mask, txnid_t txn) {
        auto remaining = mask;
        while (remaining) {
            const auto id = static_cast<unsigned>(__builtin_ctzll(remaining));
            locks_[id].finish(counts_, txn);
            remaining &= remaining - 1;
        }
        mask = 0;
    }

    void restore(std::uint64_t& mask, txnid_t txn, Name name,
                 std::optional<Holding> prior) {
        const auto id = partition(name);
        mask |= std::uint64_t{1} << id;
        locks_[id].restore(counts_, txn, name, std::move(prior));
    }

    std::optional<LockMode> held(txnid_t txn, Name name) {
        return locks_[partition(name)].held(txn, name);
    }

    bool wounded(std::uint64_t mask, txnid_t txn) {
        while (mask) {
            const auto id = static_cast<unsigned>(__builtin_ctzll(mask));
            if (locks_[id].is_wounded(txn)) return true;
            mask &= mask - 1;
        }
        return false;
    }

    Metrics metrics() const {
        Metrics result;
        for (const auto& partition : locks_) {
            result.lock_ns += partition.hold_ns.load(std::memory_order_relaxed);
            result.release_ns += partition.finish_ns.load(std::memory_order_relaxed);
            result.requests += partition.requests.load(std::memory_order_relaxed);
            result.instant_requests += partition.instants.load(std::memory_order_relaxed);
            result.waits += partition.waits.load(std::memory_order_relaxed);
            result.wounds += partition.wounds.load(std::memory_order_relaxed);
            result.wound_aborts += partition.wound_aborts.load(std::memory_order_relaxed);
        }
        result.live = counts_.live.load(std::memory_order_relaxed);
        result.peak = counts_.peak.load(std::memory_order_relaxed);
        return result;
    }

private:
    std::array<LockPartition, partition_count> locks_;
    LockPartition::Counts counts_;
    WaitPolicy policy_{WaitPolicy::WaitDie};
};

} // namespace rrl::aries::detail
