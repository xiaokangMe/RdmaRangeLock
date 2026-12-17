"""Citron 单机排他范围锁，沿用八协议的 100K、1/64、一次尝试配置。"""
from pathlib import Path
from runpy import run_path

CONFIG = run_path(str(Path(__file__).with_name("eight_100k_fraction64.py")))["CONFIG"]
CONFIG.update(name="citron-local-100k-fraction64", protocols=["citron"],
              index="v2", index_by_protocol={}, output=None, log_dir=None,
              citron_tree_height=11, citron_k=2, citron_m=4, citron_wait_us=15)
