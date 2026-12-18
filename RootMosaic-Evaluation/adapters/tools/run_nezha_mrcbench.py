from __future__ import annotations

import argparse
import json
import logging
import os
import subprocess
import sys
import time
import warnings
from pathlib import Path
from typing import Any

import psutil

sys.path.insert(0, str(Path(__file__).resolve().parent))
from mrcbench_common import canonical_service, unique_ranked_services


def service_from_nezha_pod(pod: str) -> str:
    text = str(pod or "")
    if text.startswith("ts-") and text.endswith("-service-00000"):
        return canonical_service(text[3:-14])
    if text.startswith("ts-"):
        parts = text.rsplit("-", 2)[0]
        return canonical_service(parts[3:])
    return canonical_service(text.rsplit("-", 2)[0] if "-" in text else text)


def load_prepared(metadata: Path) -> list[dict[str, Any]]:
    data = json.loads(metadata.read_text(encoding="utf-8"))
    return list(data.get("cases", []))


def write_predictions(path: Path, predictions: list[dict[str, Any]]) -> None:
    path.write_text(json.dumps(predictions, indent=2, ensure_ascii=False), encoding="utf-8")


def run_case(case: dict[str, Any], ns: str, log_template_miner) -> dict[str, Any]:
    from pattern_ranker import get_pattern, pattern_ranker

    start = time.time()
    ranking: list[dict[str, Any]] = []
    error = ""
    raw_result: list[dict[str, Any]] = []
    try:
        normal_patterns, normal_graphs, normal_alarm = get_pattern(
            case["normal_time"],
            ns,
            case["construct_data"],
            log_template_miner,
        )
        result_list, abnormal_pattern_score = pattern_ranker(
            normal_patterns,
            normal_graphs,
            case["abnormal_time"],
            ns,
            log_template_miner,
            rca_path=case["rca_data"],
        )
        raw_result = result_list
        seen: set[str] = set()
        for idx, item in enumerate(result_list):
            service = service_from_nezha_pod(str(item.get("pod", "")))
            if not service or service in seen:
                continue
            seen.add(service)
            ranking.append(
                {
                    "candidate": service,
                    "score": float(item.get("score", 0.0)),
                    "pod": item.get("pod", ""),
                    "deepth": item.get("deepth", ""),
                    "resource": item.get("resource", ""),
                    "events": item.get("events", ""),
                    "rank": idx + 1,
                }
            )
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"

    return {
        "sample_id": case["sample_id"],
        "truth_services": case.get("truth_services", []),
        "ranking": ranking,
        "raw_result": raw_result[:50],
        "normal_time": case.get("normal_time"),
        "abnormal_time": case.get("abnormal_time"),
        "elapsed_sec": round(time.time() - start, 6),
        "error": error,
    }


def run_cases_direct(cases: list[dict[str, Any]], ns: str, out_dir: Path, log_template_miner) -> None:
    predictions = []
    for idx, case in enumerate(cases, start=1):
        print(f"[nezha-full {idx}/{len(cases)}] start {case['sample_id']}", flush=True)
        pred = run_case(case, ns, log_template_miner)
        predictions.append(pred)
        top = "|".join(item["candidate"] for item in pred["ranking"][:5])
        write_predictions(out_dir / "raw_predictions.partial.json", predictions)
        print(f"[nezha-full {idx}/{len(cases)}] done {case['sample_id']} top={top} error={pred['error']}", flush=True)

    write_predictions(out_dir / "raw_predictions.json", predictions)
    print(f"saved={out_dir / 'raw_predictions.json'}")


def timeout_prediction(case: dict[str, Any], timeout_sec: int) -> dict[str, Any]:
    return {
        "sample_id": case["sample_id"],
        "truth_services": case.get("truth_services", []),
        "ranking": [],
        "raw_result": [],
        "normal_time": case.get("normal_time"),
        "abnormal_time": case.get("abnormal_time"),
        "elapsed_sec": float(timeout_sec),
        "error": f"TimeoutError: exceeded {timeout_sec}s",
    }


def kill_process_tree(proc: subprocess.Popen) -> None:
    try:
        parent = psutil.Process(proc.pid)
        descendants = parent.children(recursive=True)
        for child in reversed(descendants):
            try:
                child.kill()
            except psutil.NoSuchProcess:
                pass
        try:
            parent.kill()
        except psutil.NoSuchProcess:
            pass
        psutil.wait_procs([*descendants, parent], timeout=10)
    except psutil.NoSuchProcess:
        pass
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)
        if proc.stdout is not None:
            proc.stdout.close()


def run_cases_with_timeout(cases: list[dict[str, Any]], args, out_dir: Path, nezha_root: Path) -> None:
    timeout_sec = int(args.case_timeout_sec)
    script = Path(__file__).resolve()
    case_root = out_dir / "_case_runs"
    case_root.mkdir(parents=True, exist_ok=True)
    predictions: list[dict[str, Any]] = []
    partial_path = out_dir / "raw_predictions.partial.json"
    if args.resume and partial_path.exists():
        predictions = json.loads(partial_path.read_text(encoding="utf-8"))
        expected = [case["sample_id"] for case in cases[: len(predictions)]]
        actual = [pred["sample_id"] for pred in predictions]
        if actual != expected:
            raise ValueError("Partial predictions do not match the prepared case order")
        print(f"[nezha-full] resume after {len(predictions)} cases", flush=True)

    for idx, case in enumerate(cases[len(predictions) :], start=len(predictions) + 1):
        print(f"[nezha-full {idx}/{len(cases)}] start {case['sample_id']}", flush=True)
        case_dir = case_root / f"case_{idx:03d}"
        case_dir.mkdir(parents=True, exist_ok=True)
        case_meta = case_dir / "metadata.json"
        case_meta.write_text(json.dumps({"cases": [case]}, indent=2, ensure_ascii=False), encoding="utf-8")
        case_out = case_dir / "out"
        cmd = [
            sys.executable,
            str(script),
            "--nezha-root",
            str(nezha_root),
            "--prepared-metadata",
            str(case_meta),
            "--output-dir",
            str(case_out),
            "--ns",
            args.ns,
            "--child-mode",
        ]
        start = time.time()
        proc = subprocess.Popen(cmd, cwd=str(Path.cwd()), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        try:
            child_out, _ = proc.communicate(timeout=timeout_sec)
        except subprocess.TimeoutExpired:
            kill_process_tree(proc)
            pred = timeout_prediction(case, timeout_sec)
        else:
            result_path = case_out / "raw_predictions.json"
            if proc.returncode == 0 and result_path.exists():
                child_preds = json.loads(result_path.read_text(encoding="utf-8"))
                pred = child_preds[0] if child_preds else timeout_prediction(case, timeout_sec)
                pred["elapsed_sec"] = round(time.time() - start, 6)
            else:
                pred = {
                    "sample_id": case["sample_id"],
                    "truth_services": case.get("truth_services", []),
                    "ranking": [],
                    "raw_result": [],
                    "normal_time": case.get("normal_time"),
                    "abnormal_time": case.get("abnormal_time"),
                    "elapsed_sec": round(time.time() - start, 6),
                    "error": f"ChildProcessError: returncode={proc.returncode}; output={child_out[-500:] if child_out else ''}",
                }
        predictions.append(pred)
        top = "|".join(item["candidate"] for item in pred["ranking"][:5])
        write_predictions(partial_path, predictions)
        print(f"[nezha-full {idx}/{len(cases)}] done {case['sample_id']} top={top} error={pred['error']}", flush=True)

    write_predictions(out_dir / "raw_predictions.json", predictions)
    print(f"saved={out_dir / 'raw_predictions.json'}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the original Nezha event-graph pipeline on prepared MRCBench data.")
    parser.add_argument("--nezha-root", default="MRCBench/baselines_src/Nezha")
    parser.add_argument("--prepared-metadata", required=True)
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--ns", default="ts")
    parser.add_argument("--max-cases", type=int, default=None)
    parser.add_argument("--case-timeout-sec", type=int, default=None)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--child-mode", action="store_true")
    args = parser.parse_args()

    os.environ["NEZHA_QUIET"] = "1"
    os.environ["PYTHONWARNINGS"] = "ignore::RuntimeWarning"
    logging.disable(logging.CRITICAL)
    warnings.filterwarnings("ignore", category=RuntimeWarning)
    nezha_root = Path(args.nezha_root).resolve()
    sys.path.insert(0, str(nezha_root))
    from main import get_miner

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    cases = load_prepared(Path(args.prepared_metadata))
    if args.max_cases is not None:
        cases = cases[: args.max_cases]
    if args.case_timeout_sec is not None and not args.child_mode:
        run_cases_with_timeout(cases, args, out_dir, nezha_root)
        return

    log_template_miner = get_miner(args.ns)
    run_cases_direct(cases, args.ns, out_dir, log_template_miner)


if __name__ == "__main__":
    main()
