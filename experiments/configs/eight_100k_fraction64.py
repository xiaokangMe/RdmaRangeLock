"""流式单操作，扫描宽度在 1 到整个键空间的 1/64 之间均匀抽取。ranges 只作预分配提示。"""
from pathlib import Path
from runpy import run_path

CONFIG = run_path(str(Path(__file__).with_name("eight_protocols_hotuniq.py")))["CONFIG"]
CONFIG.update(name="eight-100k-fraction64",keys=100_000,max_attempts=1,scan_space_divisor=64)
