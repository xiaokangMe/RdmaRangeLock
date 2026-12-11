#pragma once
#include <atomic>
#include <chrono>
#include <cstdint>

namespace rrl {

// Adds the wall time of a scope into an atomic nanosecond counter. Used only by
// instrumentation paths: it must not be placed inside code that holds locks for
// a long time, and it never allocates.
class ScopeNs {
public:
    explicit ScopeNs(std::atomic<std::uint64_t>& acc)
        : acc_(acc), t0_(std::chrono::steady_clock::now()) {}
    ~ScopeNs() {
        acc_.fetch_add(static_cast<std::uint64_t>(
                           std::chrono::duration_cast<std::chrono::nanoseconds>(
                               std::chrono::steady_clock::now() - t0_).count()),
                       std::memory_order_relaxed);
    }
    ScopeNs(const ScopeNs&) = delete;
    ScopeNs& operator=(const ScopeNs&) = delete;

private:
    std::atomic<std::uint64_t>& acc_;
    std::chrono::steady_clock::time_point t0_;
};

}  // namespace rrl
