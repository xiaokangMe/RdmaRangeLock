"""Short accounting checks only. Never compare speeds in this test."""
import os
import subprocess
import sys
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from run_local_matrix import csv_row, window_row

trio = ("aries-kvl", "lomet-krl", "graefe-modes")
protocols = (*trio, "precision-lock", "deneva-single-range-lock",
             "deneva-double-range-lock", "deneva-middle-range-lock",
             "griffin", "griffin-ppl", "citron-no-wait", "citron-native")


def verify(protocol, variant=False, disable=None):
    place = "hot-unique-legacy" if variant else "hot-unique"
    index = "griffin" if protocol.startswith("griffin") else "v2"
    cmd = [sys.argv[1], "--index", index, "--cc", protocol,
           "--workload", "ycsb-e", "--keys", "1024", "--threads", "2",
           "--txns", "10000", "--range", "32", "--zipf", "1.5",
           "--seed", "8", "--duration", "1", "--format", "csv",
           "--warmup", "1" if protocol=="aries-kvl" and not variant else "0",
           "--execution-mode", "threads", "--coroutines", "1",
           "--insert-distribution", place, "--max-attempts", "3" if variant else "1"]
    if protocol != "citron-native":
        cmd += ["--wait-policy", "no-wait"]
    if protocol in trio:
        cmd += ["--named-fast-locks", "1", "--stream-key-slots", "1"]
        if variant:
            cmd += ["--stream-batch", "0", "--stream-filter", "0", "--kvl-instant", "0"]
        if disable:
            cmd += ["--"+disable.replace("_","-"), "0"]
    if protocol == "precision-lock":
        cmd += ["--precision-lock-table", "stream-slots"]
    env = dict(os.environ, RRL_LOCAL_YCSBE_SPIN_KEYS="1")
    for k in ("RRL_VERBS_CLIENT", "RRL_YCSBE_SCAN_1_64"):
        env.pop(k, None)
    r = csv_row(subprocess.check_output(cmd, env=env, text=True, timeout=25))
    assert r["window_schema"] == "window-v2" and r["cc"] == protocol, protocol
    assert r["ycsb_insert_behavior"] == place
    assert int(r["transactions"]) == sum(int(r[k]) for k in
                                    ("committed","aborted","late_commits","late_aborts"))
    assert int(r["committed_scan_rows"]) and int(r["committed_insert_ns"])
    assert int(r["committed_scan_ns"]) and int(r["committed_scans"])
    assert int(r["hot_inserts"]) == int(r["committed_inserts"]) > 0
    if not variant:
        assert int(r["hot_fallbacks"]) == 0
        assert int(r["final_rollbacks"]) == int(r["aborted"])
    if protocol in trio:
        for flag in ("stream_filter","stream_batch","kvl_instant"):
            if flag=="kvl_instant" and protocol!="aries-kvl":
                continue
            assert r[flag] == str(int(not variant and flag!=disable))
        assert 0 < int(r["slot_granted_components"]) <= int(r["lock_acquires"])
    if protocol.startswith("deneva"):
        assert r["index_impl"] == "leaf-range-kvl"
    if protocol == "deneva-double-range-lock":
        assert int(r["row_s_acquires"]) >= int(r["committed_scan_rows"])
    assert 0 <= float(r["logical_rollback_rate"]) <= 1
    print("PASS", protocol, place, disable or "default-flags" if not variant else "legacy-controls", flush=True)


if __name__ == "__main__":
    assert window_row({})["logical_rollback_rate"] == "NA"
    for cc in protocols:
        verify(cc)
    for cc in trio:
        verify(cc, True)
    for flag in ("stream_filter","stream_batch","kvl_instant"):
        verify("aries-kvl", disable=flag)
