"""The two canonical walkthroughs must keep every invariant check green."""

import unittest

from cpu_coord.scenarios import run_walkthroughs


class ScenarioWalkthroughTests(unittest.TestCase):
    def test_all_walkthrough_checks_pass(self):
        walkthroughs = run_walkthroughs()
        self.assertEqual(len(walkthroughs), 2)
        for w in walkthroughs:
            self.assertGreaterEqual(len(w.checks), 4, w.title)
            failures = [c for c in w.checks if not c["passed"]]
            self.assertEqual(
                failures, [],
                msg=f"{w.title} failed checks: "
                    + "; ".join(f"{c['name']} ({c['detail']})" for c in failures),
            )
            self.assertTrue(w.all_passed())


if __name__ == "__main__":
    unittest.main()
