#pragma once
#include "workload/workload.h"
#include <random>

namespace rrl {
// IEEE e-Science 2024 §V. Big-endian 5-byte binary strings ordered as uint40.
class GriffinPaperStream {
    static constexpr uint64_t space=1ULL<<40;
    std::mt19937_64 rng;
    TransactionTrace request;
    double scans;
    bool reads,heavy;
public:
    GriffinPaperStream(uint64_t seed,const std::string& mode)
        :rng(seed),scans(mode=="ppl-heavy"?0.5:mode=="scan"?1.0:mode=="e"?0.95:0.0),reads(mode=="a" || mode=="ppl-a"),heavy(mode=="ppl-heavy"){
        request.operations.resize(1);
    }
    uint64_t key(){return rng()&(space-1);}
    const TransactionTrace& next(){
        auto& op=request.operations.front();
        op.key=key();
        op.kind=reads?OperationKind::Read:std::bernoulli_distribution(scans)(rng)?
            OperationKind::RangeRead:OperationKind::Insert;
        op.end_key=op.kind==OperationKind::RangeRead?
            std::min(space,op.key+1+(rng()%(space/(heavy?64:4)))):op.key;
        ++request.txn_id;
        return request;
    }
};
}
