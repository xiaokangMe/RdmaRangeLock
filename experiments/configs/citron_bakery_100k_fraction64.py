"""Citron 单机 Bakery 取票与 no-wait 对照。"""
from pathlib import Path
from runpy import run_path

CONFIG = run_path(str(Path(__file__).with_name("citron_100k_fraction64.py")))["CONFIG"]
CONFIG.update(name="citron-bakery-100k-fraction64",
              protocols=["citron-native", "citron-no-wait"], citron_starvation_us=2000)
