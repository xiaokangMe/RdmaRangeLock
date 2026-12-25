"""Local two-protocol comparison. Leave the original Slots baseline unchanged."""
from pathlib import Path
from runpy import run_path

CONFIG = run_path(str(Path(__file__).with_name("eleven_local.py")))["CONFIG"]
CONFIG.update(
    name="precision-serial-griffin",
    protocols=["precision-lock", "griffin"],
    precision_lock_table="stream-serial", griffin_retry_backoff="adaptive",
    threads=[16], zipf_values=[1.5], keys=2097152, order=8, seed=8,
    scan_proportions=[.95, .90, .70, .50], max_attempts=2147483647,
    duration=10, warmup=1,
)
