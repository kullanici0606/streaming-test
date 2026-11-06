import sys
from pathlib import Path

# Airflow puts plugins/ on sys.path at runtime; do the same for the tests.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "plugins"))
