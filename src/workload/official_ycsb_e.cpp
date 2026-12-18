#include "official_ycsb_e.h"
#include <algorithm>
#include <cmath>
#include <limits>
#include <random>
#include <cstdlib>
#include <stdexcept>
#include <atomic>
#include <mutex>
#include <set>
#include <shared_mutex>
#ifdef __GLIBC__
#include <pthread.h>
#include <system_error>
#endif
#include <string>
#include <utility>
#include <unordered_map>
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
void generate_official_ycsb_e(
    TransactionTrace& transaction, const WorkloadConfig& config,
    std::mt19937_64& random, OfficialYcsbEKeyChooser& key_chooser,
    idx_key_t next_insert_key, idx_key_t acknowledged_max,
    const std::vector<idx_key_t>& initial_physical_keys,
    const std::set<idx_key_t>& inserted_physical_keys,
    const std::set<idx_key_t>& committed_logical_keys,
    std::size_t transaction_number, std::size_t& max_key, bool count_scan) {
    std::bernoulli_distribution scan_request(config.scan_proportion);
    std::uniform_int_distribution<std::size_t> scan_length(1, config.range_length);
    transaction.operations.reserve(1);
    Operation operation;
    operation.value = static_cast<std::uint64_t>(transaction_number) << 32;
    if (scan_request(random)) {
        const idx_key_t logical_start = key_chooser.next(
            random,acknowledged_max,next_insert_key,committed_logical_keys);
        // ScrambledZipfianGenerator hashes the rank once, then buildKeyName
        // hashes that generated key again because workloade uses insertorder=hashed.
        operation.key = ycsb_string_order_key(ycsb_hash_key(logical_start));

        // Optional experimental profile. The decimal-string rank domain is
        // [0, 2^63). Draw width independently from the Zipfian start.
        static const bool fraction_scan=[]{
            const char* v=std::getenv("RRL_YCSBE_SCAN_1_64");
            return v && std::string(v)=="1";
        }();
        if(fraction_scan){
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
        auto base = std::lower_bound(initial_physical_keys.begin(),
                                     initial_physical_keys.end(), operation.key);
        auto inserted = inserted_physical_keys.lower_bound(operation.key);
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

}  // namespace rrl::workload_detail


namespace rrl {
#ifdef __GLIBC__
// Scans take shared ownership once per request. Let a queued Insert publish
// its committed key before admitting another group of readers.
class StreamKeysMutex {
    pthread_rwlock_t lock_;
    static void check(int rc) {
        if (rc) throw std::system_error(rc, std::generic_category());
    }
public:
    StreamKeysMutex() {
        pthread_rwlockattr_t attr;
        check(pthread_rwlockattr_init(&attr));
        int rc = pthread_rwlockattr_setkind_np(&attr, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
        if (!rc) rc = pthread_rwlock_init(&lock_, &attr);
        pthread_rwlockattr_destroy(&attr);
        check(rc);
    }
    StreamKeysMutex(const StreamKeysMutex&) = delete;
    StreamKeysMutex& operator=(const StreamKeysMutex&) = delete;
    ~StreamKeysMutex() { pthread_rwlock_destroy(&lock_); }
    void lock_shared() { check(pthread_rwlock_rdlock(&lock_)); }
    void unlock_shared() { pthread_rwlock_unlock(&lock_); }
    void lock() { check(pthread_rwlock_wrlock(&lock_)); }
    void unlock() { pthread_rwlock_unlock(&lock_); }
};
#else
using StreamKeysMutex = std::shared_mutex;
#endif
struct OfficialYcsbEStream::Impl {
    struct PendingInsert {
        idx_key_t logical_key{0};
        idx_key_t physical_key{0};
        std::set<idx_key_t>::node_type physical_node;
        std::set<idx_key_t>::node_type logical_node;
    };

    static WorkloadConfig stream_config(const WorkloadConfig& source) {
        auto config=source;
        config.official_ycsb_e_keys=true;
        return config;
    }
    Impl(const WorkloadConfig& source, std::size_t worker_count)
        : config(stream_config(source)), chooser(config), next_txn_id(1),
          worker_count(worker_count), next_insert_key(source.key_count),
          acknowledged_max(source.key_count - 1) {
        if (!official_ycsb_e(source.kind) || !source.key_count || !source.range_length || !worker_count)
            throw std::invalid_argument("runtime YCSB-E stream requires official YCSB-E configuration and workers");
        initial_keys.reserve(source.key_count);
        for (idx_key_t key=0;key<source.key_count;++key)
            initial_keys.push_back(ycsb_string_order_key(key));
        std::sort(initial_keys.begin(),initial_keys.end());
        initial_keys.erase(std::unique(initial_keys.begin(),initial_keys.end()),initial_keys.end());
    }

    WorkloadConfig config;
    workload_detail::OfficialYcsbEKeyChooser chooser;
    std::vector<idx_key_t> initial_keys;
    std::set<idx_key_t> inserted_keys;
    bool count_scan = false;
    StreamKeysMutex keys_mutex;
    std::atomic<txnid_t> next_txn_id;
    const std::size_t worker_count;
    idx_key_t next_insert_key;
    idx_key_t acknowledged_max;
    std::mutex insert_mutex;
    std::set<idx_key_t> reserved_logical_keys;
    std::set<idx_key_t> committed_logical_keys;
    std::unordered_map<txnid_t, PendingInsert> pending_inserts;
};

OfficialYcsbEStream::OfficialYcsbEStream(const WorkloadConfig& config,std::size_t worker_count,bool count_scan)
    : impl_(std::make_unique<Impl>(config,worker_count)) { impl_->count_scan=count_scan; }
OfficialYcsbEStream::~OfficialYcsbEStream() = default;
OfficialYcsbEStream::OfficialYcsbEStream(OfficialYcsbEStream&&) noexcept = default;
OfficialYcsbEStream& OfficialYcsbEStream::operator=(OfficialYcsbEStream&&) noexcept = default;

bool OfficialYcsbEStream::next(std::size_t worker,TransactionTrace& transaction,
                               std::chrono::steady_clock::time_point deadline) {
    auto& state=*impl_;
    if(worker>=state.worker_count)throw std::out_of_range("YCSB-E worker index");
    if(std::chrono::steady_clock::now()>=deadline)return false;
    transaction={};
    transaction.txn_id=state.next_txn_id.fetch_add(1,std::memory_order_relaxed);
    const auto seed=state.config.seed + transaction.txn_id * 0x9e3779b97f4a7c15ULL;
    std::mt19937_64 random(seed);
    std::size_t max_key=0;
    {
        std::shared_lock<StreamKeysMutex> keys_guard(state.keys_mutex);
        workload_detail::generate_official_ycsb_e(
            transaction,state.config,random,state.chooser,
            state.next_insert_key,state.acknowledged_max,state.initial_keys,
            state.inserted_keys,state.committed_logical_keys,
            static_cast<std::size_t>(transaction.txn_id),max_key,state.count_scan);
    }
    if(transaction.operations.front().kind!=OperationKind::Insert)return true;

    std::lock_guard<std::mutex> guard(state.insert_mutex);
    const auto placement=state.config.insert_placement;
    idx_key_t logical_key=state.next_insert_key;
    idx_key_t hot_physical=0;
    if(placement!=InsertPlacement::HashedSequence) {
        std::shared_lock<StreamKeysMutex> hot_guard(state.keys_mutex);
        const idx_key_t hot=state.chooser.next(random,state.acknowledged_max,
            state.next_insert_key,state.committed_logical_keys);
        hot_physical=ycsb_string_order_key(hot);
    }
    while(state.reserved_logical_keys.count(logical_key) ||
          state.committed_logical_keys.count(logical_key)) {
        if(logical_key==std::numeric_limits<idx_key_t>::max())
            throw std::overflow_error("YCSB-E insert key space exhausted");
        ++logical_key;
    }
    if(logical_key==std::numeric_limits<idx_key_t>::max())
        throw std::overflow_error("YCSB-E insert key space exhausted");
    auto& operation=transaction.operations.front();
    const auto physical_key=place_insert(placement,hot_physical,
        ycsb_string_order_key(logical_key),state.initial_keys,state.inserted_keys,
        workload_detail::kMaxInsertAdvance);
    std::set<idx_key_t> physical_node_source;
    physical_node_source.insert(physical_key);
    std::set<idx_key_t> logical_node_source;
    logical_node_source.insert(logical_key);
    Impl::PendingInsert pending;
    pending.logical_key=logical_key;
    pending.physical_key=physical_key;
    pending.physical_node=physical_node_source.extract(physical_node_source.begin());
    pending.logical_node=logical_node_source.extract(logical_node_source.begin());
    const auto reservation=state.reserved_logical_keys.insert(logical_key);
    if(!reservation.second)throw std::logic_error("YCSB-E insert key reservation collision");
    try {
        const auto inserted=state.pending_inserts.emplace(transaction.txn_id,std::move(pending));
        if(!inserted.second) {
            state.reserved_logical_keys.erase(logical_key);
            throw std::logic_error("YCSB-E transaction id already has a pending insert");
        }
    } catch(...) {
        state.reserved_logical_keys.erase(logical_key);
        throw;
    }
    operation.key=physical_key;
    operation.end_key=physical_key;
    return true;
}

void OfficialYcsbEStream::complete(std::size_t worker,const TransactionTrace& transaction,bool committed) {
    auto& state=*impl_;
    if(worker>=state.worker_count)throw std::out_of_range("YCSB-E worker index");
    if(transaction.operations.empty() || transaction.operations.front().kind!=OperationKind::Insert)return;
    std::lock_guard<std::mutex> guard(state.insert_mutex);
    const auto found=state.pending_inserts.find(transaction.txn_id);
    if(found==state.pending_inserts.end() ||
       found->second.physical_key!=transaction.operations.front().key)
        throw std::logic_error("YCSB-E insert completion does not match its reservation");

    const auto logical_key=found->second.logical_key;
    if(committed) {
        std::unique_lock<StreamKeysMutex> keys_guard(state.keys_mutex);
        state.inserted_keys.insert(std::move(found->second.physical_node));
        state.committed_logical_keys.insert(std::move(found->second.logical_node));
        while(state.committed_logical_keys.erase(state.next_insert_key))
            ++state.next_insert_key;
        state.acknowledged_max=std::max(state.acknowledged_max,logical_key);
    }
    state.reserved_logical_keys.erase(logical_key);
    state.pending_inserts.erase(found);
}
}  // namespace rrl
