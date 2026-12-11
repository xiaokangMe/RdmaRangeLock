#pragma once

#include "workload/workload.h"
#include <chrono>
#include <cstdint>

namespace rrl {
struct AttemptWindow {
    using Clock = std::chrono::steady_clock;
    Clock::time_point deadline;
    std::uint64_t limit;

    template<class Run>
    void run(Run&& attempt) const {
        for (std::uint64_t i = 0; i < limit; ++i) {
            const auto start = Clock::now();
            if (start >= deadline || !attempt(i, start)) break;
        }
    }
};
template<class Ready, class Execute>
void run_transactions(OfficialYcsbEStream* stream, std::size_t worker,
                      AttemptWindow::Clock::time_point deadline, Ready ready, Execute execute) {
    TransactionTrace request;
    while (ready() && AttemptWindow::Clock::now() < deadline) {
        if (stream && !stream->next(worker, request, deadline)) break;
        bool committed;
        try {
            committed = execute(stream ? &request : nullptr);
        } catch (...) {
            if (stream) stream->complete(worker, request, false);
            throw;
        }
        if (stream) stream->complete(worker, request, committed);
    }
}
}
