"""单机 no-wait 粒度选择对照，预热 10 秒、测量 10 秒，每配置一次。"""
from pathlib import Path
from runpy import run_path
CONFIG = run_path(str(Path(__file__).with_name("eight_hotuniq_spin.py")))["CONFIG"]
CONFIG.update(name="deneva-adaptive-nowait", build="build-adaptive", threads=[32],
              protocols=["deneva-adaptive-range-lock", "deneva-single-range-lock",
                         "deneva-double-range-lock", "deneva-middle-range-lock"],
              max_attempts=1, ops=1, keys=2097152, order=128, ranges=[100],
              zipf_values=[0,1.5], wait_policies=["no-wait"], warmup=10, duration=10)
