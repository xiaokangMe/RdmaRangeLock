"""Local YCSB-E, all eleven active protocols, default scan length."""
from pathlib import Path
from runpy import run_path

CONFIG = run_path(str(Path(__file__).with_name("eight_hotuniq_optimized.py")))["CONFIG"]
CONFIG.update(
    name="eleven-local",
    protocols=[
        "aries-kvl", "lomet-krl", "graefe-modes", "precision-lock",
        "deneva-single-range-lock", "deneva-double-range-lock",
        "deneva-middle-range-lock", "griffin", "griffin-ppl",
        "citron-no-wait", "citron-native",
    ],
)
