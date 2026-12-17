"""本地八协议矩阵。沿用六协议 hot-unique 负载，两个 Griffin 使用混合索引。"""
from pathlib import Path
from runpy import run_path

CONFIG = run_path(str(Path(__file__).with_name("six_protocols_hotuniq.py")))["CONFIG"]
CONFIG.update(
    name="eight-protocols-hotuniq",
    output=None, log_dir=None,
    protocols=[*CONFIG["protocols"], "griffin", "griffin-ppl"],
    index_by_protocol={"griffin":"griffin", "griffin-ppl":"griffin"},
    wait_policies=["no-wait"], scan_proportions=[0.95],
    stream_key_slots=True,
)
