"""Deneva Middle 单机父页锁实验。"""
from pathlib import Path
from runpy import run_path

CONFIG = run_path(str(Path(__file__).with_name("eight_100k_fraction64.py")))["CONFIG"]
CONFIG.update(name="deneva-middle-100k-fraction64", protocols=["deneva-middle-range-lock"],
              index="v2", index_by_protocol={}, output=None, log_dir=None)
