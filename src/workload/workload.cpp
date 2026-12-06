#include "workload/workload.h"
#include "official_ycsb_e.h"
#include "legacy_ycsb_e_skew.h"

#include <algorithm>
#include <set>
#include <cmath>
#include <cctype>
#include <limits>
#include <random>
#include <memory>
#include <stdexcept>
#include <unordered_set>

namespace rrl {

namespace {

struct Zipf {
    std::vector<double> c;
    explicit Zipf(size_t n, double theta) : c(n) {
        double z = 0;
        for (size_t i = 1; i <= n; i++) z += 1.0 / std::pow(double(i), theta);
        double s = 0;
        for (size_t i = 1; i <= n; i++) {
            s += (1.0 / std::pow(double(i), theta)) / z;
            c[i - 1] = s;
        }
        if (!c.empty()) c.back() = 1;
    }
    idx_key_t get(std::mt19937_64& g) const {
        if (c.empty()) return 0;
        double x = std::generate_canonical<double, 53>(g);
        return idx_key_t(std::lower_bound(c.begin(), c.end(), x) - c.begin());
    }
};

idx_key_t key(std::mt19937_64& g, const WorkloadConfig& c, const Zipf& z) {
    if (!c.key_count) return 0;
    const std::string distribution=WorkloadTrace::key_distribution(c);
    if (distribution=="hotspot") {
        // YCSB HotspotIntegerGenerator: choose hot/cold set, then sample
        // uniformly inside it. No key hashing: the hot interval is [0, hot).
        const auto hot=static_cast<idx_key_t>(static_cast<long double>(c.key_count)*c.hotspot_data_fraction);
        const bool hit=std::bernoulli_distribution(c.hotspot_opn_fraction)(g);
        return hit ? std::uniform_int_distribution<idx_key_t>(0,hot-1)(g)
                   : std::uniform_int_distribution<idx_key_t>(hot,c.key_count-1)(g);
    }
    return distribution=="ordered-zipf" ? z.get(g)
                            : std::uniform_int_distribution<idx_key_t>(0, c.key_count - 1)(g);
}

void ycsb_point(TransactionTrace& transaction, const WorkloadConfig& config,
                std::mt19937_64& random, const Zipf& zipf,
                size_t transaction_number, size_t& max_key) {
    const double read_ratio = config.kind == WorkloadKind::YcsbA ? .5 : .95;
    std::bernoulli_distribution read(read_ratio);
    std::unordered_set<idx_key_t> selected;
    transaction.operations.reserve(config.operations_per_transaction);
    size_t rejected = 0;
    for (size_t operation_number = 0;
         operation_number < config.operations_per_transaction;) {
        const idx_key_t key_value = key(random, config, zipf);
        if (config.ycsb_unique_keys && !selected.insert(key_value).second) {
            if (++rejected >= 1048576)
                throw std::invalid_argument(
                    "YCSB unique-key sampling exhausted; reduce skew or request count");
            continue;
        }
        const auto kind = read(random) ? OperationKind::Read : OperationKind::Update;
        const auto value = (uint64_t(transaction_number) << 32) | operation_number;
        transaction.operations.push_back({kind, key_value, key_value, value});
        max_key = std::max(max_key, static_cast<size_t>(key_value));
        ++operation_number;
    }
}
void payment(TransactionTrace& t, const WorkloadConfig& c, size_t n, size_t& mx) {
    idx_key_t w = n % std::max<size_t>(1, c.key_count), d = 1000000 + w * 10 + n % 10,
              u = 2000000 + w * 30000 + n % 30000;
    t.operations = {{OperationKind::Update, w, w, n + 1},
                    {OperationKind::Update, d, d, n + 2},
                    {OperationKind::Update, u, u, n + 3}};
    mx = std::max(mx, size_t(u));
}

void new_order(TransactionTrace& t, const WorkloadConfig& c, std::mt19937_64& g, size_t n,
               size_t& mx) {
    idx_key_t w = n % std::max<size_t>(1, c.key_count), d = 1000000 + w * 10 + n % 10,
              u = 2000000 + w * 30000 + n % 30000;
    t.operations = {{OperationKind::Read, w, w, n + 1},
                    {OperationKind::Read, u, u, n + 2},
                    {OperationKind::Update, d, d, n + 3}};
    std::uniform_int_distribution<idx_key_t> item(0, std::max<size_t>(1, c.key_count) - 1);
    for (size_t i = 0; i < c.tpcc_items_per_order; i++) {
        idx_key_t ik = 3000000 + item(g), sk = 4000000 + w * std::max<size_t>(1, c.key_count) + item(g);
        t.operations.push_back({OperationKind::Read, ik, ik, n + i + 4});
        t.operations.push_back({OperationKind::Update, sk, sk, n + i + 5});
        mx = std::max(mx, size_t(sk));
    }
    mx = std::max(mx, size_t(u));
}

}  // namespace

const char* WorkloadTrace::key_distribution(const WorkloadConfig& c) {
    if (c.request_distribution=="auto") {
        if (c.kind==WorkloadKind::YcsbESkew) return "hotspot";
        if (official_ycsb_e(c.kind))
            return c.zipf_theta > 0 ? "scrambled-zipfian" : "uniform";
        return c.zipf_theta>0 ? "ordered-zipf" : "uniform";
    }
    if (c.request_distribution=="hotspot") {
        if (official_ycsb_e(c.kind))
            throw std::invalid_argument("official YCSB-E supports zipfian or uniform requests");
        return "hotspot";
    }
    if (c.request_distribution=="uniform") return "uniform";
    if (c.request_distribution=="zipfian")
        return official_ycsb_e(c.kind)
            ? (c.zipf_theta > 0 ? "scrambled-zipfian" : "uniform")
            : (c.zipf_theta>0 ? "ordered-zipf" : "uniform");
    throw std::invalid_argument("request distribution must be auto, uniform, zipfian or hotspot");
}

WorkloadKind WorkloadTrace::parse_kind(const std::string& in) {
    std::string v;
    for (char x : in) v += char(std::tolower((unsigned char)x));
    if (v == "a" || v == "ycsb-a") return WorkloadKind::YcsbA;
    if (v == "b" || v == "ycsb-b") return WorkloadKind::YcsbB;
    if (v == "e" || v == "ycsb-e") return WorkloadKind::YcsbE;
    if (v == "e-skew" || v == "ycsb-e-skew") return WorkloadKind::YcsbESkew;
    if (v == "payment" || v == "tpcc-payment") return WorkloadKind::TpccPayment;
    if (v == "new-order" || v == "tpcc-new-order") return WorkloadKind::TpccNewOrder;
    throw std::invalid_argument("unknown workload: " + in);
}

const char* WorkloadTrace::name(WorkloadKind k) {
    switch (k) {
        case WorkloadKind::YcsbA: return "ycsb-a";
        case WorkloadKind::YcsbB: return "ycsb-b";
        case WorkloadKind::YcsbE: return "ycsb-e";
        case WorkloadKind::YcsbESkew: return "ycsb-e-skew";
        case WorkloadKind::TpccPayment: return "tpcc-payment";
        case WorkloadKind::TpccNewOrder: return "tpcc-new-order";
    }
    return "unknown";
}

WorkloadTrace WorkloadTrace::generate(const WorkloadConfig& c) {
    const bool ycsb_kind = c.kind == WorkloadKind::YcsbA || c.kind == WorkloadKind::YcsbB || is_ycsb_e(c.kind);
    if (ycsb_kind && c.ycsb_unique_keys && !official_ycsb_e(c.kind) &&
        (!c.key_count || c.operations_per_transaction > c.key_count))
        throw std::invalid_argument("YCSB unique requests must not exceed key_count");
    if (official_ycsb_e(c.kind) && !c.key_count)
        throw std::invalid_argument("official YCSB-E requires at least one initial record");
    if (!std::isfinite(c.zipf_theta) || c.zipf_theta < 0)
        throw std::invalid_argument("zipf theta must be finite and nonnegative");
    if (official_ycsb_e(c.kind)) {
        if (c.read_proportion != 0.0 || c.update_proportion != 0.0)
            throw std::invalid_argument("official YCSB-E supports scan/insert only");
        if (!std::isfinite(c.scan_proportion) || !std::isfinite(c.insert_proportion) ||
            c.scan_proportion < 0.0 || c.insert_proportion < 0.0 ||
            std::abs(c.scan_proportion + c.insert_proportion - 1.0) > 1e-9)
            throw std::invalid_argument("official YCSB-E scan/insert proportions must sum to 1");
    }
    if (is_ycsb_e(c.kind) && !c.range_length)
        throw std::invalid_argument("YCSB-E scan width must be positive");
    if (c.kind == WorkloadKind::YcsbESkew &&
        c.key_count > std::numeric_limits<idx_key_t>::max() - c.range_length)
        throw std::invalid_argument("YCSB-E skew key/range arithmetic overflows");
    if (deneva_insert_trace(c) &&
        (c.key_count > std::numeric_limits<idx_key_t>::max() / kDenevaKeyScale ||
         c.hierarchy_bucket_width > std::numeric_limits<idx_key_t>::max() / kDenevaKeyScale))
        throw std::invalid_argument("Deneva fixed-point key/bucket overflow");
    const std::string distribution=key_distribution(c);
    if (!std::isfinite(c.hotspot_data_fraction) || c.hotspot_data_fraction<0 || c.hotspot_data_fraction>1 ||
        !std::isfinite(c.hotspot_opn_fraction) || c.hotspot_opn_fraction<0 || c.hotspot_opn_fraction>1)
        throw std::invalid_argument("hotspot fractions must be finite and in [0,1]");
    if (ycsb_kind && distribution=="hotspot") {
        const auto hot=static_cast<size_t>(static_cast<long double>(c.key_count)*c.hotspot_data_fraction);
        const auto cold=c.key_count-hot;
        if ((!hot && c.hotspot_opn_fraction>0) || (!cold && c.hotspot_opn_fraction<1))
            throw std::invalid_argument("hotspot selects an empty key set");
        const auto available=c.hotspot_opn_fraction==1 ? hot : c.hotspot_opn_fraction==0 ? cold : c.key_count;
        if (c.ycsb_unique_keys && c.operations_per_transaction>available)
            throw std::invalid_argument("hotspot active set cannot supply unique request count");
    }
    WorkloadTrace t;
    t.config_ = c;
    t.config_.official_ycsb_e_keys = official_ycsb_e(c.kind);
    t.config_.operations_per_transaction = workload_operations_per_transaction(c);
    std::mt19937_64 g(c.seed);
    Zipf z(distribution=="ordered-zipf" ? c.key_count : 0, c.zipf_theta);
    std::unique_ptr<workload_detail::OfficialYcsbEKeyChooser> official_key_chooser;
    idx_key_t next_insert_key = c.key_count;
    idx_key_t acknowledged_max = c.key_count - 1;
    std::vector<idx_key_t> official_initial_keys;
    std::set<idx_key_t> official_inserted_keys;
    std::set<idx_key_t> official_committed_logical_keys;
    if (official_ycsb_e(c.kind)) {
        official_key_chooser =
            std::make_unique<workload_detail::OfficialYcsbEKeyChooser>(c);
        official_initial_keys.reserve(c.key_count);
        for (idx_key_t logical = 0; logical < c.key_count; ++logical)
            official_initial_keys.push_back(ycsb_string_order_key(logical));
        std::sort(official_initial_keys.begin(), official_initial_keys.end());
        official_initial_keys.erase(
            std::unique(official_initial_keys.begin(), official_initial_keys.end()),
            official_initial_keys.end());
    }
    t.transactions_.reserve(c.transaction_count);
    for (size_t i = 0; i < c.transaction_count; i++) {
        TransactionTrace x;
        x.txn_id = i + 1;
        if (c.kind == WorkloadKind::TpccPayment) payment(x, c, i, t.max_key_);
        else if (c.kind == WorkloadKind::TpccNewOrder) new_order(x, c, g, i, t.max_key_);
        else if (c.kind == WorkloadKind::YcsbE) {
            workload_detail::generate_official_ycsb_e(
                x, c, g, *official_key_chooser, next_insert_key, acknowledged_max,
                official_initial_keys, official_inserted_keys,
                official_committed_logical_keys,i,t.max_key_);
            if(x.operations.front().kind==OperationKind::Insert) {
                const auto inserted_key=x.operations.front().key;
                official_inserted_keys.insert(inserted_key);
                official_committed_logical_keys.insert(next_insert_key);
                acknowledged_max=next_insert_key++;
            }
        }
        else if (c.kind == WorkloadKind::YcsbESkew)
            workload_detail::generate_legacy_ycsb_e_skew(
                x, c, g, [&](std::mt19937_64& random) { return key(random, c, z); },
                i, t.max_key_);
        else
            ycsb_point(x, c, g, z, i, t.max_key_);
        t.transactions_.push_back(std::move(x));
    }
    return t;
}

WorkloadTrace WorkloadTrace::from_transactions(const WorkloadConfig& config,
                                              std::vector<TransactionTrace> transactions) {
    WorkloadTrace trace;
    trace.config_ = config;
    trace.config_.transaction_count = transactions.size();
    trace.transactions_ = std::move(transactions);
    for (const auto& txn : trace.transactions_)
        for (const auto& op : txn.operations)
            trace.max_key_ = std::max(trace.max_key_,
                                      static_cast<std::size_t>(std::max(op.key, op.end_key)));
    return trace;
}


}  // namespace rrl
