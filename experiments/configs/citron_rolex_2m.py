"""单机 Citron 两种等待策略和无事务锁 ROLEX，启动时用 --max-attempts 选择尝试上限。"""
from pathlib import Path
from runpy import run_path
CONFIG = run_path(str(Path(__file__).with_name("eight_protocols_hotuniq.py")))["CONFIG"]
CONFIG.update(name="citron-rolex-2m", build="build-rolex-native",
              protocols=["citron-native","citron-no-wait","none"],
              index="v2", index_by_protocol={"none":"rolex-upstream"},
              threads=[1,32], zipf_values=[0,0.5,0.9,1.5], keys=2097152,
              ranges=[100], ops=1, max_attempts=1, warmup=10, duration=10,
              citron_tree_height=11, citron_k=2, citron_m=4,
              citron_wait_us=15, citron_starvation_us=2000)
