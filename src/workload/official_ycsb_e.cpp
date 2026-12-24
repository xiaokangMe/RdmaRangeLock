#include "official_ycsb_e.h"
#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <random>
#include <cstdlib>
#include <stdexcept>
#include <atomic>
#include <mutex>
#include <set>
#include <shared_mutex>
#include <memory>
#include <thread>
#include <string>
#include <utility>
namespace rrl::workload_detail {
namespace {
// Upper bound on how far a zipf-drawn insert may walk before it falls back
// to the sequential frontier (hot regions are dense, so this only guards the
// pathological case).
constexpr std::size_t kMaxInsertAdvance = 4096;
constexpr std::uint64_t kYcsbZipfianItemCount = 10000000001ULL;
constexpr double kYcsbDefaultZeta = 26.46902820178302;
double zeta_tail_sum(std::uint64_t count, double theta) {
    constexpr std::uint64_t exact_terms = 100000;
    const auto end = static_cast<double>(count);
    double sum = 0;
    for (std::uint64_t i = 1; i <= exact_terms; ++i)
        sum += 1.0 / std::pow(static_cast<double>(i), theta);
    if (count <= exact_terms) return sum;
    const double first = static_cast<double>(exact_terms);
    const double integral = theta == 1.0
        ? std::log(end / first)
        : (std::pow(end, 1.0 - theta) - std::pow(first, 1.0 - theta)) / (1.0 - theta);
    sum += integral;
    sum += (std::pow(first, -theta) + std::pow(end, -theta)) / 2.0;
    sum += theta / 12.0 * (std::pow(first, -theta - 1.0) - std::pow(end, -theta - 1.0));
    const double p = theta * (theta + 1.0) * (theta + 2.0) / 720.0;
    sum -= p * (std::pow(first, -theta - 3.0) - std::pow(end, -theta - 3.0));
    const double q = theta * (theta + 1.0) * (theta + 2.0) *
                     (theta + 3.0) * (theta + 4.0) / 30240.0;
    sum += q * (std::pow(first, -theta - 5.0) - std::pow(end, -theta - 5.0));
    return sum;
}
double zipfian_zeta(double theta) {
    if (theta == 0.99) return kYcsbDefaultZeta;
    return zeta_tail_sum(kYcsbZipfianItemCount, theta);
}
}  // namespace
OfficialYcsbEKeyChooser::OfficialYcsbEKeyChooser(const WorkloadConfig& config)
    : theta_(std::string(WorkloadTrace::key_distribution(config)) == "uniform" ? 0.0 : config.zipf_theta) {
    // Exactly YCSB's CoreWorkload: expectednewkeys = opcount * insertproportion * 2
    // (2 is YCSB's fudge factor), generator range = insertstart + insertcount +
    // expectednewkeys, i.e. an inclusive span of insertcount + expectednewkeys + 1.
    const double expected_new_keys =
        static_cast<double>(config.transaction_count) * config.insert_proportion * 2.0;
    zipf_modulus_ = config.key_count + static_cast<idx_key_t>(expected_new_keys) + 1;
    if (zipf_modulus_ == 0) zipf_modulus_ = 1;
    zetan_ = zipfian_zeta(theta_);
    zeta2theta_ = 1.0 + std::pow(0.5, theta_);
    alpha_ = theta_ == 1.0 ? 0.0 : 1.0 / (1.0 - theta_);
    eta_ = theta_ == 1.0 ? 0.0
        : (1.0 - std::pow(2.0 / kYcsbZipfianItemCount, 1.0 - theta_)) /
              (1.0 - zeta2theta_ / zetan_);
}
idx_key_t OfficialYcsbEKeyChooser::next(
    std::mt19937_64& random, idx_key_t acknowledged_max,
    idx_key_t contiguous_key_count,
    const std::set<idx_key_t>& committed_out_of_order) {
    const auto committed = [&](idx_key_t key) {
        return key <= acknowledged_max &&
               (key < contiguous_key_count || committed_out_of_order.count(key) != 0);
    };
    if (theta_ == 0.0) {
        for (;;) {
            const auto key=std::uniform_int_distribution<idx_key_t>(0,acknowledged_max)(random);
            if(committed(key))return key;
        }
    }
    if (theta_ == 1.0) {
        for (;;) {
            const double u = std::generate_canonical<double, 53>(random);
            const auto rank = static_cast<std::uint64_t>(
                std::exp(u * std::log(static_cast<double>(kYcsbZipfianItemCount))));
            const auto key = ycsb_hash_key(rank) % zipf_modulus_;
            if (committed(key)) return key;
        }
    }
    for (;;) {
        const double u = std::generate_canonical<double, 53>(random);
        const double uz = u * zetan_;
        std::uint64_t rank = 0;
        if (uz < 1.0) rank = 0;
        else if (uz < 1.0 + std::pow(0.5, theta_)) rank = 1;
        else {
            const double sample = kYcsbZipfianItemCount * std::pow(eta_ * u - eta_ + 1.0, alpha_);
            rank = sample >= kYcsbZipfianItemCount
                ? kYcsbZipfianItemCount - 1 : static_cast<std::uint64_t>(sample);
        }
        const idx_key_t key = ycsb_hash_key(rank) % zipf_modulus_;
        if (committed(key)) return key;
    }
}
static bool fraction_scan_enabled() {
    static const bool fraction_scan=[]{
        const char* v=std::getenv("RRL_YCSBE_SCAN_1_64");
        return v && std::string(v)=="1";
    }();
    return fraction_scan;
}
static void generate_selected_request(
    TransactionTrace& transaction, const WorkloadConfig& config,
    std::mt19937_64& random, OfficialYcsbEKeyChooser& key_chooser,
    idx_key_t next_insert_key, idx_key_t acknowledged_max,
    const std::vector<idx_key_t>& initial_physical_keys,
    const std::set<idx_key_t>& inserted_physical_keys,
    const std::set<idx_key_t>& committed_logical_keys,
    std::size_t transaction_number, std::size_t& max_key, bool count_scan, bool scan) {
    std::uniform_int_distribution<std::size_t> scan_length(1, config.range_length);
    transaction.operations.reserve(1);
    Operation operation;
    operation.value = static_cast<std::uint64_t>(transaction_number) << 32;
    if (scan) {
        // ScrambledZipfianGenerator hashes the rank once, then buildKeyName
        // hashes that generated key again because workloade uses insertorder=hashed.
        const auto rank=key_chooser.next(random,acknowledged_max,next_insert_key,committed_logical_keys);
        operation.key=ycsb_string_order_key(ycsb_hash_key(rank));

        // Optional experimental profile. The decimal-string rank domain is
        // [0, 2^63). Draw width independently from the Zipfian start.
        if(fraction_scan_enabled()){
            constexpr idx_key_t space=idx_key_t{1}<<63;
            const auto width=std::uniform_int_distribution<idx_key_t>(1,space/64)(random);
            operation.end_key=std::min(space,operation.key+width);
            operation.kind=OperationKind::RangeRead;
            max_key=std::max(max_key,static_cast<std::size_t>(operation.end_key));
            transaction.operations.push_back(operation);
            return;
        }

        if (count_scan) {
            operation.kind = OperationKind::RangeRead;
            transaction.scan_count = scan_length(random);
            transaction.operations.push_back(operation);
            return;
        }
        auto inserted = inserted_physical_keys.lower_bound(operation.key);
        auto base = std::lower_bound(initial_physical_keys.begin(),
                                     initial_physical_keys.end(), operation.key);
        const auto requested = scan_length(random);
        std::size_t count = 0;
        idx_key_t last = operation.key;
        while (count < requested &&
               (base != initial_physical_keys.end() ||
                inserted != inserted_physical_keys.end())) {
            if (inserted == inserted_physical_keys.end() ||
                (base != initial_physical_keys.end() && *base < *inserted)) {
                last = *base++;
            } else if (base == initial_physical_keys.end() || *inserted < *base) {
                last = *inserted++;
            } else {
                last = *base;
                ++base;
                ++inserted;
            }
            ++count;
        }
        if (base == initial_physical_keys.end() &&
            inserted == inserted_physical_keys.end()) {
            if (last == std::numeric_limits<idx_key_t>::max())
                throw std::invalid_argument("YCSB-E scan endpoint overflows");
            operation.end_key = last + 1;
        } else {
            operation.end_key = inserted == inserted_physical_keys.end()
                ? *base
                : base == initial_physical_keys.end()
                    ? *inserted
                    : std::min(*base, *inserted);
        }
        operation.kind = OperationKind::RangeRead;
        operation.value |= count;
    } else {
        operation.kind = OperationKind::Insert;
        if (next_insert_key == std::numeric_limits<idx_key_t>::max())
            throw std::invalid_argument("YCSB-E insert key overflows");
        operation.key = ycsb_string_order_key(next_insert_key);
        operation.end_key = operation.key;
    }
    max_key = std::max(max_key, static_cast<std::size_t>(
        std::max(operation.key, operation.end_key)));
    transaction.operations.push_back(operation);
}

void generate_official_ycsb_e(
    TransactionTrace& transaction, const WorkloadConfig& config,
    std::mt19937_64& random, OfficialYcsbEKeyChooser& key_chooser,
    idx_key_t next_insert_key, idx_key_t acknowledged_max,
    const std::vector<idx_key_t>& initial_physical_keys,
    const std::set<idx_key_t>& inserted_physical_keys,
    const std::set<idx_key_t>& committed_logical_keys,
    std::size_t transaction_number, std::size_t& max_key, bool count_scan) {
    generate_selected_request(transaction,config,random,key_chooser,next_insert_key,
        acknowledged_max,initial_physical_keys,inserted_physical_keys,committed_logical_keys,
        transaction_number,max_key,count_scan,std::bernoulli_distribution(config.scan_proportion)(random));
}

}  // namespace rrl::workload_detail


namespace rrl {
static void stream_backoff(unsigned& spins) {
    if (++spins == 256) {
        spins = 0;
        std::this_thread::yield();
    }
#if defined(__x86_64__) || defined(__i386__)
    else __builtin_ia32_pause();
#endif
}

// Serialize only logical key bookkeeping. Poll with loads while busy so
// waiters do not continually invalidate the owner's cache line.
class InsertMutex {
    std::mutex mutex;
    const bool spin;
    alignas(64) std::atomic<bool> busy{false};
public:
    explicit InsertMutex(bool active) : spin(active) {}
    void lock() {
        if (!spin) return mutex.lock();
        unsigned spins = 0, delay = 1;
        for (;;) {
            if (!busy.load(std::memory_order_relaxed) &&
                !busy.exchange(true, std::memory_order_acquire)) return;
            // Space out retries to avoid
            // all waiters contending for the cache line on every handoff.
            for (unsigned i=0;i<delay;++i) stream_backoff(spins);
            if (delay < 32) delay *= 2;
        }
    }
    void unlock() {
        if (!spin) return mutex.unlock();
        busy.store(false, std::memory_order_release);
    }
};
// Each partition owns a sorted, distinct union of initial and committed
// physical keys. Pending entries are invisible to scans. Acquire partitions
// in increasing order, then the logical mutex, never in reverse.
struct OfficialYcsbEStream::Impl {
    struct Pending {
        txnid_t id;
        idx_key_t physical, logical;
        std::set<idx_key_t>::node_type node;
        Pending(txnid_t txn,idx_key_t key,idx_key_t number)
            : id(txn),physical(key),logical(number) {
            std::set<idx_key_t> tmp;
            node=tmp.extract(tmp.insert(number).first);
        }
    };
    struct alignas(64) Part {
        std::shared_mutex mutex;
        // Split only during reservation. A block's lower fence stays
        // fixed until the next split, even if inserts complete out of order.
        struct Block {
            idx_key_t lower=0;
            std::vector<idx_key_t> keys;
        };
        std::vector<Block> blocks{Block{}};
        std::vector<Pending> pending;
        // Cache only a fully committed hot walk. Keys never disappear,
        // so stale hits remain valid and misses just cost another probe.
        std::atomic<idx_key_t> exhausted{0};
        static constexpr std::size_t target=256;

        std::size_t locate(idx_key_t k) const {
            return std::upper_bound(blocks.begin()+1,blocks.end(),k,
                [](idx_key_t key,const Block& b){return key<b.lower;})-blocks.begin()-1;
        }
        void split(std::size_t i) {
            auto& v=blocks[i].keys;
            const auto n=v.size()/2;
            Block right;
            right.lower=v[n];
            right.keys.reserve(std::max(target,v.size()-n+pending.size()+1));
            right.keys.assign(v.begin()+n,v.end());
            blocks.insert(blocks.begin()+i+1,std::move(right));
            blocks[i].keys.resize(n);
        }
        void initialize() {
            auto& keys=blocks.front().keys;
            std::sort(keys.begin(),keys.end());
            keys.erase(std::unique(keys.begin(),keys.end()),keys.end());
            for(std::size_t i=0;i<blocks.size();++i)
                while(blocks[i].keys.size()>target)split(i);
        }
        void commit(idx_key_t k) {
            auto& keys=blocks[locate(k)].keys;
            auto pos=std::lower_bound(keys.begin(),keys.end(),k);
            if(pos==keys.end() || *pos!=k)keys.insert(pos,k);
        }
        bool endpoint(idx_key_t k,std::size_t& remaining,idx_key_t& end) const {
            for(auto i=locate(k);i<blocks.size();++i) {
                const auto& keys=blocks[i].keys;
                auto it=keys.begin();
                if(k>blocks[i].lower)it=std::lower_bound(it,keys.end(),k);
                const auto n=std::size_t(keys.end()-it);
                if(n>remaining) {
                    end=it[remaining];
                    remaining=0;
                    return true;
                }
                remaining-=n;
                if(n)end=keys.back()+1;
            }
            return false;
        }
        idx_key_t available(idx_key_t k,idx_key_t limit) const {
            for(auto i=locate(k);k<=limit;++i) {
                auto last=i+1<blocks.size()?std::min(limit,blocks[i+1].lower-1):limit;
                k=probe(blocks[i].keys,k,last);
                if(k<=last)break;
            }
            return k;
        }
        // In a sorted distinct vector, keys[i]-i is nondecreasing.
        // Jump over a dense committed run without probing every key.
        idx_key_t probe(const std::vector<idx_key_t>& keys,idx_key_t k,idx_key_t limit) const {
            auto it=std::lower_bound(keys.begin(),keys.end(),k);
            while(k<=limit) {
                if(it!=keys.end() && *it==k) {
                    auto first=it;
                    auto hi=keys.end();
                    while(it!=hi) {
                        auto mid=it+(hi-it)/2;
                        if(*mid==k+idx_key_t(mid-first))it=mid+1;
                        else hi=mid;
                    }
                    k+=it-first;
                    if(k>limit)break;
                }
                if(std::none_of(pending.begin(),pending.end(),
                    [k](const Pending& p){return p.physical==k;}))break;
                ++k;
            }
            return k;
        }
        void reserve(Pending p) {
            // Ensure completion cannot allocate when the caller has already
            // committed. Allow for all outstanding reservations in this part.
            auto i=locate(p.physical);
            if(blocks[i].keys.size()>=target) {
                split(i);
                if(p.physical>=blocks[i+1].lower)++i;
            }
            auto& keys=blocks[i].keys;
            const auto needed=keys.size()+pending.size()+1;
            if(keys.capacity()<needed)keys.reserve(std::max(needed,keys.size()*2));
            pending.push_back(std::move(p));
        }
    };
    WorkloadConfig config;
    workload_detail::OfficialYcsbEKeyChooser chooser;
    const std::size_t worker_count;
    bool count_scan=false;
    // Use the high bits of the 63-bit decimal rank. Target 128 initial
    // keys per partition, capped at 16384 locks for large datasets.
    unsigned shift=63;
    std::unique_ptr<Part[]> parts;
    alignas(64) std::atomic<txnid_t> next_txn_id{1};
    alignas(64) std::atomic<idx_key_t> published_max,contiguous;
    std::atomic<uint64_t> revision{0};
    // Shared only by publishers. Wide scans and repeated retries briefly
    // block publication instead of accumulating thousands of partition locks.
    std::shared_mutex publication;
    InsertMutex logical_mutex;
    idx_key_t fresh;
    std::set<idx_key_t> recycled, committed_after_gap;

    static WorkloadConfig stream_config(WorkloadConfig c) {
        c.official_ycsb_e_keys=true;
        return c;
    }
    Impl(const WorkloadConfig& source,std::size_t workers,bool spin)
        : config(stream_config(source)),chooser(config),worker_count(workers),
          published_max(config.key_count-1),contiguous(config.key_count),
          logical_mutex(spin),fresh(config.key_count) {
        if(!official_ycsb_e(config.kind)||!config.key_count||!config.range_length||!workers)
            throw std::invalid_argument("runtime YCSB-E stream requires official YCSB-E configuration and workers");
        while(shift>49 && config.key_count/size()>128)--shift;
        parts=std::make_unique<Part[]>(size());
        for(idx_key_t i=0;i<config.key_count;++i) {
            auto k=ycsb_string_order_key(i);
            parts[k>>shift].blocks.front().keys.push_back(k);
        }
        for(std::size_t i=0;i<size();++i)parts[i].initialize();
    }
    std::size_t size() const {return std::size_t{1}<<(63-shift);}

    idx_key_t reserve(txnid_t id,idx_key_t hot) {
        idx_key_t logical;
        {
            std::lock_guard<InsertMutex> lock(logical_mutex);
            if(!recycled.empty()) {
                logical=*recycled.begin();
                recycled.erase(recycled.begin());
            } else {
                if(fresh==std::numeric_limits<idx_key_t>::max())
                    throw std::overflow_error("YCSB-E insert key space exhausted");
                logical=fresh++;
            }
        }
        try {
            const auto mode=config.insert_placement;
            if(mode==InsertPlacement::HotUnique) {
                // Keep placing new keys before the first committed successor.
                // This preserves overlap even after many more inserts than the
                // scan length. The owning partition serializes reservations;
                // outstanding keys stay invisible to scans until publication.
                auto& part=parts[hot>>shift];
                std::unique_lock<std::shared_mutex> lock(part.mutex);
                const auto limit=std::min(hot+(idx_key_t{1}<<32),
                                          hot|((idx_key_t{1}<<shift)-1));
                auto candidate=limit;
                if(limit>hot) {
                    std::size_t zero=0;
                    idx_key_t successor=0;
                    if(part.endpoint(hot+1,zero,successor))
                        candidate=std::min(candidate,successor-1);
                }
                while(candidate>hot && std::any_of(part.pending.begin(),part.pending.end(),
                    [&](const Pending& x){return x.physical==candidate;}))--candidate;
                // Never silently redirect a saturated hot insert to another key.
                if(candidate<=hot)
                    throw std::overflow_error("aligned hot gap exhausted");
                part.reserve({id,candidate,logical});
                return candidate;
            }
            if(mode!=InsertPlacement::HotUniqueLegacy) {
                auto key=mode==InsertPlacement::HashedSequence ? ycsb_string_order_key(logical) : hot;
                auto& part=parts[key>>shift];
                std::unique_lock<std::shared_mutex> lock(part.mutex);
                part.reserve({id,key,logical});
                return key;
            }
            constexpr auto last=(idx_key_t{1}<<63)-1;
            std::unique_lock<std::shared_mutex> stable(publication,std::defer_lock);
            bool fallback=parts[hot>>shift].exhausted.load(std::memory_order_relaxed)==hot+1;
            for(;;) {
                auto k=fallback ? ycsb_string_order_key(logical) : hot;
                auto limit=fallback ? last : std::min(last,hot+workload_detail::kMaxInsertAdvance);
                bool replay=false;
                while(k<=limit) {
                    auto& part=parts[k>>shift];
                    auto end=std::min(limit,k|((idx_key_t{1}<<shift)-1));
                    std::unique_lock<std::shared_mutex> lock(part.mutex);
                    const auto start=k;
                    k=part.available(k,end);
                    if(k<=end) {
                        part.reserve({id,k,logical});
                        return k;
                    }
                    // A rollback could reopen a skipped slot while walking
                    // into the next partition or the sequential fallback.
                    if(std::any_of(part.pending.begin(),part.pending.end(),
                        [=](const Pending& p){return start<=p.physical && p.physical<=end;})) {
                        if(!stable) {
                            replay=true;
                            break;
                        }
                    } else if(!fallback && start==hot && end==limit) {
                        part.exhausted.store(hot+1,std::memory_order_relaxed);
                    }
                }
                if(replay) {
                    stable.lock();
                    fallback=false;
                    // Restart both walks with completions paused.
                    continue;
                }
                if(fallback)break;
                fallback=true;
            }
            throw std::overflow_error("YCSB-E fallback key space exhausted");
        } catch(...) {
            std::lock_guard<InsertMutex> lock(logical_mutex);
            recycled.insert(logical);
            throw;
        }
    }
    void finish(txnid_t id,idx_key_t key,bool committed) {
        std::shared_lock<std::shared_mutex> publish(publication);
        auto& part=parts[key>>shift];
        std::unique_lock<std::shared_mutex> lock(part.mutex);
        auto it=std::find_if(part.pending.begin(),part.pending.end(),
            [&](const Pending& p){return p.id==id && p.physical==key;});
        if(it==part.pending.end())
            throw std::logic_error("YCSB-E insert completion does not match its reservation");
        auto logical=it->logical;
        if(committed)part.commit(key);
        auto node=std::move(it->node);
        if(it!=part.pending.end()-1)*it=std::move(part.pending.back());
        part.pending.pop_back();
        std::lock_guard<InsertMutex> guard(logical_mutex);
        if(!committed) {
            recycled.insert(std::move(node));
            return;
        }
        auto next=contiguous.load();
        if(logical==next) {
            ++next;
            while(committed_after_gap.erase(next))++next;
            contiguous.store(next);
        } else committed_after_gap.insert(std::move(node));
        if(logical>published_max.load())published_max.store(logical);
        ++revision;
    }

    struct Snapshot {
        idx_key_t upper;
        uint64_t version;
        bool exact;
        bool fixed;
    };
    idx_key_t choose(std::mt19937_64& rng,Snapshot& snap,uint64_t seed) {
        static const std::set<idx_key_t> empty;
        // Read the monotone prefix first. Any accepted key in this prefix
        // was committed at the instant we sampled the upper bound.
        const auto prefix=contiguous.load();
        snap.upper=published_max.load();
        snap.exact=false;
        snap.fixed=chooser.fixed_domain(prefix);
        auto k=chooser.next(rng,snap.upper,snap.upper+1,empty);
        if(k<prefix)return k;
        std::lock_guard<InsertMutex> lock(logical_mutex);
        snap.exact=true;
        snap.version=revision.load();
        if(snap.upper!=published_max.load()) {
            snap.upper=published_max.load();
            rng.seed(seed);
            (void)std::bernoulli_distribution(config.scan_proportion)(rng);
        } else if(k<contiguous.load() || committed_after_gap.count(k))return k;
        return chooser.next(rng,snap.upper,contiguous.load(),committed_after_gap);
    }

    void scan(TransactionTrace& tx,std::mt19937_64& rng,uint64_t seed) {
        using Pin=std::shared_lock<std::shared_mutex>;
        bool wide=false;
        for(unsigned attempt=0;;++attempt) {
            Pin first,second;
            std::vector<Pin> extra;
            std::unique_lock<std::shared_mutex> stable(publication,std::defer_lock);
            if(wide || attempt>=6)stable.lock();
            Snapshot snap{};
            auto rank=choose(rng,snap,seed);
            Operation op;
            op.kind=OperationKind::RangeRead;
            op.key=ycsb_string_order_key(config.insert_placement==InsertPlacement::HotUnique
                ? rank : ycsb_hash_key(rank));
            op.value=uint64_t(tx.txn_id)<<32;
            if(workload_detail::fraction_scan_enabled()) {
                constexpr idx_key_t space=idx_key_t{1}<<63;
                auto width=std::uniform_int_distribution<idx_key_t>(1,space/64)(rng);
                op.end_key=std::min(space,op.key+width);
            } else {
                auto remaining=std::uniform_int_distribution<std::size_t>(1,config.range_length)(rng);
                const auto requested=remaining;
                if(count_scan)tx.scan_count=remaining;
                else {
                    op.end_key=op.key+1;
                    auto start=op.key>>shift;
                    for(auto i=start;i<size();++i) {
                        auto& part=parts[i];
                        Pin one;
                        if(stable)one=Pin(part.mutex);
                        else {
                            if(i-start>=16) {
                                wide=true;
                                break;
                            }
                            if(i==start)first=Pin(part.mutex);
                            else if(i==start+1)second=Pin(part.mutex);
                            else extra.emplace_back(part.mutex);
                        }
                        if(part.endpoint(i==start ? op.key : 0,remaining,op.end_key))break;
                    }
                    op.value|=requested-remaining;
                }
            }
            // All visited partitions remain pinned. A changed draw domain
            // requires replay, including rejection of logical holes.
            const bool consistent=snap.fixed || (published_max.load()==snap.upper &&
                       (!snap.exact || revision.load()==snap.version));
            if(stable || (!wide && (consistent || count_scan || workload_detail::fraction_scan_enabled()))) {
                tx.operations.push_back(op);
                return;
            }
            rng.seed(seed);
            (void)std::bernoulli_distribution(config.scan_proportion)(rng);
        }
    }
};

OfficialYcsbEStream::OfficialYcsbEStream(const WorkloadConfig& config,std::size_t worker_count,bool count_scan, bool spin_keys)
    : impl_(std::make_unique<Impl>(config,worker_count,spin_keys)) { impl_->count_scan=count_scan; }
OfficialYcsbEStream::~OfficialYcsbEStream() = default;
OfficialYcsbEStream::OfficialYcsbEStream(OfficialYcsbEStream&&) noexcept = default;
OfficialYcsbEStream& OfficialYcsbEStream::operator=(OfficialYcsbEStream&&) noexcept = default;

bool OfficialYcsbEStream::next(std::size_t worker,TransactionTrace& transaction,
                               std::chrono::steady_clock::time_point deadline) {
    auto& state=*impl_;
    if(worker>=state.worker_count)throw std::out_of_range("YCSB-E worker index");
    if(std::chrono::steady_clock::now()>=deadline)return false;
    transaction.operations.clear();
    transaction.operations.reserve(1);
    transaction.scan_count=0;
    transaction.insert_anchor=0;
    transaction.txn_id=state.next_txn_id.fetch_add(1,std::memory_order_relaxed);
    const auto seed=state.config.seed + transaction.txn_id * 0x9e3779b97f4a7c15ULL;
    std::mt19937_64 random(seed);
    // The operation draw uses no shared key state. Keep the first PRNG
    // refill outside the read section without changing the draw order.
    const bool scan=std::bernoulli_distribution(state.config.scan_proportion)(random);
    if(scan) {
        state.scan(transaction,random,seed);
        return true;
    }
    Impl::Snapshot snap{};
    auto hot=state.config.insert_placement==InsertPlacement::HashedSequence ?
        0 : ycsb_string_order_key(state.choose(random,snap,seed));
    transaction.insert_anchor=hot;
    auto physical_key=state.reserve(transaction.txn_id,hot);
    transaction.operations.push_back({OperationKind::Insert,physical_key,physical_key,
                                      std::uint64_t(transaction.txn_id)<<32});
    return true;
}

void OfficialYcsbEStream::complete(std::size_t worker,const TransactionTrace& transaction,bool committed) {
    auto& state=*impl_;
    if(worker>=state.worker_count)throw std::out_of_range("YCSB-E worker index");
    if(transaction.operations.empty() || transaction.operations.front().kind!=OperationKind::Insert)return;
    auto key=transaction.operations.front().key;
    if(key>>63)throw std::logic_error("YCSB-E invalid physical key");
    state.finish(transaction.txn_id,key,committed);
}
}  // namespace rrl
