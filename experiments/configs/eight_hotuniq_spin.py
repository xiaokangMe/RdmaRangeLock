"""本地八协议 2M hot-unique。统一启用键集和插入互斥锁自旋。"""
from pathlib import Path
from runpy import run_path

CONFIG = run_path(str(Path(__file__).with_name("eight_protocols_hotuniq.py")))["CONFIG"]
CONFIG.update(name="eight-hotuniq-spin", build="build-rolex-native", spin_keys=True)
