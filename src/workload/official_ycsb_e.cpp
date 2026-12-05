#include "official_ycsb_e.h"
#include <algorithm>
#include <cmath>
#include <limits>
#include <random>
#include <stdexcept>
namespace rrl::workload_detail {
namespace {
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
    : theta_(WorkloadTrace::key_distribution(config) == "uniform" ? 0.0 : config.zipf_theta) {
    const long double expected_new_keys =
        static_cast<long double>(config.transaction_count) * 0.05L * 2.0L;
    const long double keyspace = static_cast<long double>(config.key_count) + std::floor(expected_new_keys) + 1.0L;
    if (keyspace > std::numeric_limits<idx_key_t>::max())
        throw std::invalid_argument("YCSB-E scrambled keyspace overflows");
    keyspace_size_ = static_cast<idx_key_t>(keyspace);
    zetan_ = zipfian_zeta(theta_);
    zeta2theta_ = 1.0 + std::pow(0.5, theta_);
    alpha_ = theta_ == 1.0 ? 0.0 : 1.0 / (1.0 - theta_);
    eta_ = theta_ == 1.0 ? 0.0
        : (1.0 - std::pow(2.0 / kYcsbZipfianItemCount, 1.0 - theta_)) /
              (1.0 - zeta2theta_ / zetan_);
}
idx_key_t OfficialYcsbEKeyChooser::next(std::mt19937_64& random, idx_key_t acknowledged_max) {
    if (theta_ == 0.0)
        return std::uniform_int_distribution<idx_key_t>(0, acknowledged_max)(random);
    if (theta_ == 1.0) {
        for (;;) {
            const double u = std::generate_canonical<double, 53>(random);
            const auto rank = static_cast<std::uint64_t>(
                std::exp(u * std::log(static_cast<double>(kYcsbZipfianItemCount))));
            const auto key = ycsb_hash_key(rank) % keyspace_size_;
            if (key <= acknowledged_max) return key;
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
        const idx_key_t key = ycsb_hash_key(rank) % keyspace_size_;
        if (key <= acknowledged_max) return key;
    }
}
void generate_official_ycsb_e(
    TransactionTrace& transaction, const WorkloadConfig& config,
    std::mt19937_64& random, OfficialYcsbEKeyChooser& key_chooser,
    idx_key_t& next_insert_key, idx_key_t& acknowledged_max,
    std::vector<idx_key_t>& initial_physical_keys,
    std::vector<idx_key_t>& inserted_physical_keys,
    std::size_t transaction_number, std::size_t& max_key) {
    std::bernoulli_distribution scan_request(0.95);
    std::uniform_int_distribution<std::size_t> scan_length(1, config.range_length);
    transaction.operations.reserve(1);
    Operation operation;
    operation.value = static_cast<std::uint64_t>(transaction_number) << 32;
    if (scan_request(random)) {
        const idx_key_t logical_start = key_chooser.next(random, acknowledged_max);
        // ScrambledZipfianGenerator hashes the rank once, then buildKeyName
        // hashes that generated key again because workloade uses insertorder=hashed.
        operation.key = ycsb_string_order_key(ycsb_hash_key(logical_start));

        auto base = std::lower_bound(initial_physical_keys.begin(),
                                     initial_physical_keys.end(), operation.key);
        auto inserted = std::lower_bound(inserted_physical_keys.begin(),
                                         inserted_physical_keys.end(), operation.key);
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
        const idx_key_t logical_insert = next_insert_key++;
        operation.key = ycsb_string_order_key(logical_insert);
        operation.end_key = operation.key;

        // A pre-generated trace models acknowledgements in trace order. It cannot
        // know the completion order of concurrent runtime inserts.
        acknowledged_max = logical_insert;
        const auto position = std::lower_bound(inserted_physical_keys.begin(),
                                               inserted_physical_keys.end(), operation.key);
        inserted_physical_keys.insert(position, operation.key);
    }
    max_key = std::max(max_key, static_cast<std::size_t>(
        std::max(operation.key, operation.end_key)));
    transaction.operations.push_back(operation);
}

}  // namespace rrl::workload_detail
