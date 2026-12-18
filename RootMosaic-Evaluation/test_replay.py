"""Run with python -B -m unittest -v test_replay."""
import ast
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from reproduce import ROOT, compare, evaluate, indexed, load, read, split
from stage_adapters import stage
from multirca_bench.scripts.run_tt_baro_eadro_fold4 import baro_predict
from rootmosaic_eval.metrics import score_ranking


class TestReplay(unittest.TestCase):
    def test_replay(self):
        with tempfile.TemporaryDirectory() as temp:
            dest = Path(temp)
            tables, figure = evaluate(dest)
            compare(dest,tables,figure)
            self.assertEqual(len(read(dest/"per_case.csv")),7140)
            self.assertEqual(len(read(dest/"paired_observations.csv")),8100)
            self.assertEqual(Counter(x["status"] for x in read(dest/"manuscript_comparison.csv")),
                             {"match":268,"DIFFERENT":50,"unsupported_group":3})
            paper = {(x["table"],x["group"],x["metric"]):float(x["paper"])
                     for x in read(ROOT/"reference/manuscript.csv") if x["dataset"]=="RM-TT"}
            for x in read(dest/"historical_aggregates.csv"):
                self.assertEqual(float(x["archived"]),paper[x["table"],x["group"],x["metric"]])
            for f in (dest/"per_case.csv",dest/"figure5.csv",dest/"manuscript_comparison.csv"):
                self.assertEqual(read(f),read(ROOT/"results"/f.name))

    def test_tt_baro_ranking(self):
        services = load(ROOT/"config/RM-TT/baro.json")["candidate_services"]["services"]
        features = load(ROOT/"config/RM-TT/baro_inputs.json")
        expected = indexed(read(ROOT/"data/RM-TT/predictions/baro.csv"),"sample_id")
        self.assertEqual(features.keys(),expected.keys())
        for sid,values in features.items():
            item = {"service_features":{k:{"metric_score_max":v} for k,v in values.items()}}
            result = [v["entity"] for v in baro_predict(item,services)]
            self.assertEqual(result,split(expected[sid]["predicted_entities"]))

    def test_metrics(self):
        self.assertEqual(score_ranking(["a","a","b"],["a","b"])["FullHit@R"],1)
        self.assertEqual(score_ranking(["a","x","b"],["a","b"])["FullHit@R"],0)
        self.assertEqual(score_ranking([],["a"])["Hit@3"],0)
        with self.assertRaises(ValueError):
            indexed([{"id":1},{"id":1}],"id")

    def test_adapter_layout(self):
        with tempfile.TemporaryDirectory() as temp:
            dest = Path(temp)/"workspace"
            stage(dest)
            for file in dest.rglob("*.py"):
                ast.parse(file.read_text(encoding="utf-8"))
            for ds in ("rm_tt","rm_rs_20261001"):
                target = dest/"outputs/rootmosaic_eval"/ds
                for i in range(4):
                    f = target/f"F{i}"
                    self.assertEqual(load(f/"test_sample_ids.json"),load(f/"metadata.json")["test_sample_ids"])


if __name__=="__main__":
    unittest.main()
