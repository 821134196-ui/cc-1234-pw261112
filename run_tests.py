#!/usr/bin/env python3
"""Run the full cpu_coord unittest suite with no third-party dependencies.

Usage:
    python3 run_tests.py
"""

import os
import sys
import unittest

ROOT = os.path.dirname(os.path.abspath(__file__))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)


def main() -> int:
    loader = unittest.TestLoader()
    suite = loader.discover(
        os.path.join(ROOT, "tests"),
        pattern="test_*.py",
        top_level_dir=ROOT,
    )
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
