"""Local YCSB-E, uniform scan widths up to 1/64 of the physical key space."""
from pathlib import Path
from runpy import run_path

CONFIG = run_path(str(Path(__file__).with_name("eleven_local.py")))["CONFIG"]
CONFIG.update(name="eleven-local-wide", scan_space_divisor=64)
