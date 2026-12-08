#include <atomic>
#include <chrono>
#include <cstdio>
#include <memory>
#include <cstdlib>
#include <thread>
#include <vector>

#include "concurrency_control/lock_manager/lock_manager.h"

using namespace rrl;

int main(int argc, char** argv) {
    const int threads = argc > 1 ? std::atoi(argv[1]) : 8;
    const long names = argc > 2 ? std::atol(argv[2]) : 2097152;
    const int units = argc > 3 ? std::atoi(argv[3]) : 48;
    const long holdns = argc > 4 ? std::atol(argv[4]) : 0;
    const int secs = argc > 5 ? std::atoi(argv[5]) : 3;

    auto owner = std::make_unique<LockManager>();
    LockManager& lm = *owner;
    lm.set_bucket_width(64);
    lm.set_named_fast_path(true);

    std::atomic<long> ops{0}, lock_ns{0}, rel_ns{0};
    std::vector<std::thread> workers;
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back([&, t] {
            unsigned long long seed = 12345ULL + 7919ULL * t;
            txnid_t tid = 1 + static_cast<txnid_t>(t) * 1000000000ULL;
            std::vector<KeyRangeEnt> batch;
            batch.reserve(units);
            const auto stop = std::chrono::steady_clock::now() + std::chrono::seconds(secs);
            while (std::chrono::steady_clock::now() < stop) {
                seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
                long base = static_cast<long>((seed >> 17) % static_cast<unsigned long long>(names));
                batch.clear();
                for (int i = 0; i < units; ++i) {
                    long k = base + i;
                    if (k >= names) k -= names;
                    KeyRangeEnt r = KeyRangeEnt::half_open(k, k + 1);
                    r.name_key = static_cast<idx_key_t>(k);
                    r.has_name = true;
                    batch.push_back(r);
                }
                const auto t0 = std::chrono::steady_clock::now();
                const RC rc = lm.lock_named_batch(tid, LockMode::LometS_N, batch,
                                                  LockKind::LometKeyRange, nullptr);
                const auto t1 = std::chrono::steady_clock::now();
                if (rc != RCOK) { ++tid; continue; }
                if (holdns > 0) {
                    const auto hold_until = t1 + std::chrono::nanoseconds(holdns);
                    while (std::chrono::steady_clock::now() < hold_until) {}
                }
                lm.unlock_all(tid);
                const auto t2 = std::chrono::steady_clock::now();
                ops.fetch_add(1, std::memory_order_relaxed);
                lock_ns.fetch_add(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count(),
                    std::memory_order_relaxed);
                rel_ns.fetch_add(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(t2 - t1 - std::chrono::nanoseconds(holdns)).count(),
                    std::memory_order_relaxed);
                ++tid;
            }
        });
    }
    for (auto& w : workers) w.join();
    const long n = ops.load();
    std::printf("threads=%d names=%ld units=%d hold=%ldns ops=%ld lock_us=%.2f rel_us=%.2f\n",
                threads, names, units, holdns, n,
                n ? static_cast<double>(lock_ns.load()) / n / 1000.0 : 0.0,
                n ? static_cast<double>(rel_ns.load()) / n / 1000.0 : 0.0);
    return 0;
}
