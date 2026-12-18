#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <string>

#include "txn/policy_workload.h"
#include "txn/workload.h"

namespace rrl::system::standalone {

struct IntegrationOptions {
    std::size_t citron_tree_height{0},citron_k{2},citron_m{4},citron_wait_us{15},citron_starvation_us{2000};
    std::size_t rolex_epsilon{32},rolex_segment_keys{2048},rolex_arena_leaves{0},rolex_hugepages{0};
    std::size_t griffin_queue{8192},griffin_sync_limit{64};
    std::map<std::string,std::size_t*> fields() {
        return {{"citron_tree_height",&citron_tree_height},{"citron_k",&citron_k},
            {"citron_starvation_us",&citron_starvation_us},{"citron_m",&citron_m},{"citron_wait_us",&citron_wait_us},
            {"rolex_epsilon",&rolex_epsilon},{"rolex_segment_keys",&rolex_segment_keys},
            {"rolex_arena_leaves",&rolex_arena_leaves},{"rolex_hugepages",&rolex_hugepages},
            {"griffin_queue",&griffin_queue},{"griffin_sync_limit",&griffin_sync_limit}};
    }
};

struct StandaloneRunOptions {
    WorkloadConfig workload{};
    IntegrationOptions integration{};
    PolicyRunConfig policy{};
    bool measured{false};
    bool lock_only{false};
    std::size_t order{128};
    std::string index_name{"v2"};
    std::string cc{"none"};
    std::string citron_variant;
    std::string rdma_host{"127.0.0.1"};
    std::uint16_t rdma_port{19876};
    std::uint16_t data_port{0};
    std::size_t tree_timeout{10000};
    std::size_t griffin_queue{8192};
    std::size_t griffin_sync_limit{64};
    std::size_t rdma_connections{0};
    bool csv{false};
    bool bucket_auto{false};
    bool hot_schedule{false};
    std::size_t scheduled_hot_key{0};
    std::size_t scheduled_hot_transactions{0};
};

StandaloneRunOptions parse_standalone_options(int argc, char** argv);
std::size_t auto_bucket_width(WorkloadKind kind);
std::size_t resolve_connection_count(std::size_t threads, std::size_t requested);
int derive_citron_tree_height(std::uint64_t keys);
void load_config(const std::string& path, WorkloadConfig& config,
                 std::string& index_name, std::string& cc, std::size_t& order,
                 std::string& host, std::uint16_t& port, std::size_t& connections,
                 bool& bucket_auto, PolicyRunConfig& policy, bool& measured,
                 std::uint16_t& data_port, std::size_t& tree_timeout,
                 std::size_t& griffin_queue, std::size_t& griffin_sync_limit,
                 IntegrationOptions& extra);

}  // namespace rrl::system::standalone
