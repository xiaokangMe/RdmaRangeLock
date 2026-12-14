#pragma once

#include <algorithm>
#include "common/types.h"
#include <atomic>
#include <cstdint>
#include <shared_mutex>
#include <vector>

namespace rrl::storage {

struct PlainRid {
    rid_t rid;
    std::uint64_t value;
};

struct PlainPageState {};

template<class Entry, class RidValueType = PlainRid, class State = PlainPageState>
struct ClusteredPage : State {
    using RidValue = RidValueType;
    struct Cluster {
        idx_key_t key;
        std::vector<RidValue> rids;
    };

    std::uint64_t id{0};
    std::atomic<std::uint64_t> version{1};
    bool leaf{true}, sm{false}, retired{false};
    std::vector<Entry> keys;
    std::vector<Cluster> clusters;
    std::vector<ClusteredPage*> children;
    ClusteredPage *parent{nullptr}, *prev{nullptr}, *next{nullptr};
    mutable std::shared_mutex latch;

    template<class Probe, class Compare>
    std::size_t child_slot(const Probe& probe, Compare compare) const {
        return static_cast<std::size_t>(
            std::upper_bound(keys.begin(), keys.end(), probe, compare) - keys.begin());
    }

    template<class Key, class Compare>
    std::size_t cluster_slot(const Key& key, Compare compare) const {
        const auto found = std::lower_bound(
            clusters.begin(), clusters.end(), key,
            [&](const Cluster& cluster, const Key& value) {
                return compare(cluster.key, value);
            });
        return static_cast<std::size_t>(found - clusters.begin());
    }

    template<class Probe, class Compare>
    std::size_t rid_slot(const Cluster& cluster, const Probe& probe, bool strict, Compare compare) const {
        const auto found = strict
            ? std::upper_bound(cluster.rids.begin(), cluster.rids.end(), probe,
                  [&](const Probe& value, const RidValue& rid) { return compare(value, rid.rid); })
            : std::lower_bound(cluster.rids.begin(), cluster.rids.end(), probe,
                  [&](const RidValue& rid, const Probe& value) { return compare(rid.rid, value); });
        return static_cast<std::size_t>(found - cluster.rids.begin());
    }

    Entry split_records_into(ClusteredPage& right, std::size_t records) {
        auto remaining = records / 2;
        auto cut = clusters.begin();
        while (remaining >= cut->rids.size()) {
            remaining -= cut->rids.size();
            ++cut;
        }
        right.clusters.reserve(clusters.end() - cut);
        if (remaining) {
            auto& tail = right.clusters.emplace_back(Cluster{cut->key, {}});
            auto first = cut->rids.begin() + remaining;
            tail.rids.assign(first, cut->rids.end());
            cut->rids.erase(first, cut->rids.end());
            ++cut;
        }
        for (auto it = cut; it != clusters.end(); ++it)
            right.clusters.push_back(std::move(*it));
        clusters.erase(cut, clusters.end());
        const auto& head = right.clusters.front();
        const auto& rid = head.rids.front();
        return {head.key, rid.rid, rid.value};
    }
};

}
