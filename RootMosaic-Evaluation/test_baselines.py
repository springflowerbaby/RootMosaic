"""Check the independent entry points against the unified evaluation."""
import subprocess
import sys
import tempfile
import unittest
from argparse import Namespace
from pathlib import Path

from baseline_cli import ROOT, commands, load, read


class EntryPoints(unittest.TestCase):
    def test_replay_each(self):
        with tempfile.TemporaryDirectory() as temp:
            for method, name in load(ROOT/"config/methods.json").items():
                entry = ROOT/"baselines"/method/"run.py"
                subprocess.run([sys.executable, "-B", entry, "--out", temp], check=True,
                               stdout=subprocess.PIPE, cwd=temp)
                for ds in ("RM-TT", "RM-RS"):
                    for fn, key, value in [("table4.csv", "group", method), ("figure5.csv", "method", name)]:
                        ref = [row for row in read(ROOT/"results"/fn)
                               if row["dataset"] == ds and row[key] == value]
                        self.assertEqual(len(ref), 1)
                        actual = read(Path(temp)/method/ds/fn)
                        self.assertEqual(len(actual), 1)
                        self.assertEqual(actual[0].keys(), ref[0].keys())
                        for key, expected in ref[0].items():
                            value = actual[0][key]
                            if key.endswith("_sd") and expected != "N/A":
                                # statistics.stdev can differ in the last bit between Python versions.
                                self.assertAlmostEqual(float(value), float(expected), delta=1e-15)
                            else:
                                self.assertEqual(value, expected)

    def test_pair_lookup(self):
        from inspect_pair import inspect_pair
        rows = read(ROOT/"results/paired_observations.csv")
        for ds, method in [("RM-TT", "eadro"), ("RM-RS", "diagfusion"), ("RM-RS", "baro")]:
            for same in ["True", "False"]:
                row = next(x for x in rows if x["dataset"] == ds and x["method"] == method
                           and x["same_fold"] == same)
                detail = inspect_pair(ds, method, row["pair_id"])
                self.assertEqual(detail["transition"], "n"+row["single_hit"]+row["multi_hit"])
                for side in ["single", "multi"]:
                    self.assertEqual(detail[side]["test_fold"], row[side+"_fold"])
                if method == "eadro":
                    self.assertEqual(detail["single"]["checkpoint_sha256"] == detail["multi"]["checkpoint_sha256"],
                                     same == "True")

    def test_native_plans(self):
        sources = load(ROOT/"config/sources.json")
        for method in load(ROOT/"config/methods.json"):
            cfg = load(ROOT/"baselines"/method/"config.json")
            self.assertEqual(cfg["source"], sources[cfg["upstream"]]["permalink"])
            for ds, info in cfg["datasets"].items():
                for path in info["records"] + info["adapters"]:
                    self.assertTrue((ROOT/path).is_file(), path)
                for fold in range(4):
                    args = Namespace(fold=fold, hawkes_python="python", hawkes_deps=".",
                                     legacy_site=".", upstream_args=[], rca_json=None)
                    steps = commands(cfg, ds, args)
                    self.assertEqual(list(steps), info["steps"])
                    for cmd in steps.values():
                        if cmd[1] == "-m":
                            script = ROOT/"adapters"/(cmd[2].replace(".", "/") + ".py")
                        elif cmd[1] == "tt_baro.py":
                            script = ROOT/"adapters"/cmd[1]
                        else:
                            script = ROOT/"adapters/tools"/Path(cmd[1]).name
                        source = script.read_text(encoding="utf-8")
                        for option in cmd:
                            if option.startswith("--"):
                                self.assertIn(option, source, str(script))


if __name__ == "__main__":
    unittest.main()
