#pragma once

#include "workload/workload.h"
#include <chrono>
#include <stdexcept>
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
// Installed before starting workers, removed only after all workers join.
// One synchronous channel per worker. The executor owns all local retries.
struct RemoteRequests {
    virtual void begin(std::size_t worker)=0;
    virtual void receive(std::size_t worker,TransactionTrace& request)=0;
    virtual void reply(std::size_t worker,bool committed,bool stop)=0;
    virtual ~RemoteRequests()=default;
};
inline RemoteRequests* remote_requests=nullptr;

template<class Ready, class Execute>
void run_transactions(OfficialYcsbEStream* stream, std::size_t worker,
                      AttemptWindow::Clock::time_point deadline, Ready ready, Execute execute) {
    TransactionTrace request;
    if (auto* rpc=remote_requests) {
        if(!stream) throw std::logic_error("RPC requires a streaming executor");
        rpc->begin(worker);
        for(;;) {
            rpc->receive(worker,request);
            const bool committed=ready() && AttemptWindow::Clock::now()<deadline && execute(&request);
            const bool stop=!ready() || AttemptWindow::Clock::now()>=deadline;
            rpc->reply(worker,committed,stop);
            if(stop)return;
        }
    }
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
