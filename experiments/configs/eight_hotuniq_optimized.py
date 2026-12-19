"""单机 2M hot-unique 对照。开启负载生成器自旋，Precision 使用单操作事务槽。"""
from pathlib import Path
from runpy import run_path

CONFIG = run_path(str(Path(__file__).with_name("eight_hotuniq_spin.py")))["CONFIG"]
CONFIG.update(name="eight-hotuniq-optimized", precision_lock_table="stream-slots")
