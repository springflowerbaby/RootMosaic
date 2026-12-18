from __future__ import annotations

import argparse
import json
import pickle
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pandas as pd
import torch
from torch.utils.data import DataLoader

sys.path.insert(0, str(Path(__file__).resolve().parent))
from mrcbench_common import REC_SHOP_EDGES, score_ranking, summarize, unique_ranked_services, write_csv, write_json


def parse_k_values(text: str) -> list[int]:
    return [int(part.strip()) for part in text.split(",") if part.strip()]


def load_pickle(path: Path) -> Any:
    with path.open("rb") as fr:
        return pickle.load(fr)


def metrics_to_frame(
    metrics_arr: np.ndarray,
    services: list[str],
    metrics: list[str],
    start_time: int = 0,
    step: int = 1,
) -> pd.DataFrame:
    # LagRCA expects feature columns in the form "<metric>&<instance>".
    rows: dict[str, Any] = {"time": np.arange(start_time, start_time + metrics_arr.shape[1] * step, step)}
    for service_idx, service in enumerate(services):
        for metric_idx, metric in enumerate(metrics):
            rows[f"{metric}&{service}"] = metrics_arr[service_idx, :, metric_idx].astype(float)
    return pd.DataFrame(rows)


def build_normal_frame(
    train_chunks: dict[str, dict[str, Any]],
    services: list[str],
    metrics: list[str],
    normal_steps: int,
    row_stride: int,
    max_train_rows: int | None,
) -> pd.DataFrame:
    frames: list[pd.DataFrame] = []
    current_time = 0
    for item in train_chunks.values():
        arr = np.asarray(item["metrics"], dtype=np.float32)
        seg = arr[:, : min(normal_steps, arr.shape[1]), :]
        if row_stride > 1:
            seg = seg[:, ::row_stride, :]
        df = metrics_to_frame(seg, services, metrics, start_time=current_time)
        current_time += len(df)
        frames.append(df)
        if max_train_rows is not None and current_time >= max_train_rows:
            break

    if not frames:
        raise ValueError("No training chunks available for LagRCA normal data.")
    normal_df = pd.concat(frames, ignore_index=True)
    if max_train_rows is not None:
        normal_df = normal_df.iloc[:max_train_rows].reset_index(drop=True)
    return normal_df


def build_adj(services: list[str]) -> np.ndarray:
    index = {service: idx for idx, service in enumerate(services)}
    adj = np.zeros((len(services), len(services)), dtype=np.float32)
    for left, right in REC_SHOP_EDGES:
        if left in index and right in index:
            adj[index[left], index[right]] = 1.0
            adj[index[right], index[left]] = 1.0
    return adj


def fit_normalizer(df: pd.DataFrame) -> tuple[pd.Series, pd.Series]:
    feature_cols = [col for col in df.columns if col != "time"]
    mean = df[feature_cols].mean(axis=0)
    std = df[feature_cols].std(axis=0).replace(0, 1.0).fillna(1.0)
    return mean, std


def apply_normalizer(df: pd.DataFrame, mean: pd.Series, std: pd.Series) -> pd.DataFrame:
    out = df.copy()
    feature_cols = [col for col in out.columns if col != "time"]
    out[feature_cols] = ((out[feature_cols] - mean[feature_cols]) / std[feature_cols]).replace([np.inf, -np.inf], 0.0).fillna(0.0)
    return out


def make_config(services: list[str], batch_size: int, topk: int, device: torch.device) -> SimpleNamespace:
    return SimpleNamespace(
        data_set="MRCBENCH_RECSHOP195",
        max_length=512,
        batch_size=batch_size,
        topk=topk,
        device=str(device),
        seed=42,
        all_enum={service: idx for idx, service in enumerate(services)},
    )


def train_model(lagrca_root: Path, normal_df: pd.DataFrame, adj: np.ndarray | None, args, device: torch.device):
    sys.path.insert(0, str(lagrca_root))
    from model.LagRCA import LagRCA
    from module.DataProcessor import DataProcessor, TimeWindowDataset
    from module.RootCauseScorer import RootCauseScorer

    config = make_config(args.services, args.batch_size, args.topk, device)
    data_processor = DataProcessor(normal_df, config, window_size=args.window_size, stride=args.stride)
    config.instance_metric_count_dict = data_processor.instance_metric_count_dict
    train_dataset = TimeWindowDataset(data_processor, config)
    if len(train_dataset) == 0:
        raise ValueError("LagRCA training dataset is empty; increase normal_steps/max_train_rows.")
    train_loader = DataLoader(train_dataset, batch_size=args.batch_size, shuffle=False)

    first_batch = next(iter(train_loader))
    x_window = first_batch[0]
    y_window = first_batch[2]
    metric_num = y_window.shape[1]
    input_dim = x_window.shape[-1]

    model = LagRCA(
        config,
        device=device,
        adj=adj,
        metric_num=metric_num,
        input_dim=input_dim,
        hidden_dim=args.hidden_dim,
        sca_hidden_dim=args.hidden_dim,
    ).to(device)
    optimizer = torch.optim.Adam(model.parameters(), lr=args.lr)

    model.train()
    for epoch in range(args.epochs):
        epoch_loss = 0.0
        batch_count = 0
        for x_window, _, y_window in train_loader:
            x_window = x_window.to(device)
            y_window = y_window.to(device)
            optimizer.zero_grad()
            loss = model(x_window, y_window)
            if not torch.isfinite(loss):
                print("[lagrca] skip non-finite training loss", flush=True)
                continue
            loss.backward()
            finite_grads = True
            for param in model.parameters():
                if param.grad is not None and not torch.isfinite(param.grad).all():
                    finite_grads = False
                    break
            if not finite_grads:
                optimizer.zero_grad(set_to_none=True)
                print("[lagrca] skip non-finite gradients", flush=True)
                continue
            if args.grad_clip and args.grad_clip > 0:
                torch.nn.utils.clip_grad_norm_(model.parameters(), args.grad_clip)
            optimizer.step()
            epoch_loss += float(loss.item())
            batch_count += 1
        avg_loss = epoch_loss / batch_count if batch_count else 0.0
        print(f"[lagrca] epoch {epoch + 1}/{args.epochs} loss={avg_loss:.6f}", flush=True)

    scorer = RootCauseScorer(alpha=1.0, beta=0.01, config=config, device=device)
    return model, scorer, config, DataProcessor, TimeWindowDataset


def rank_case(
    case_df: pd.DataFrame,
    labels: list[str],
    model,
    scorer,
    config,
    DataProcessor,
    TimeWindowDataset,
    args,
    device: torch.device,
) -> tuple[list[str], str]:
    if len(case_df) < args.window_size:
        return [], "short_case_window"

    try:
        case_processor = DataProcessor(case_df, config, window_size=args.window_size, stride=args.stride)
        test_dataset = TimeWindowDataset(case_processor, config)
        test_loader = DataLoader(test_dataset, batch_size=args.test_batch_size, shuffle=False)
        if len(test_dataset) == 0:
            return [], "empty_case_windows"

        all_score = None
        score_count = 0
        model.eval()
        with torch.no_grad():
            for x_window, _, y_window in test_loader:
                x_window = x_window.to(device)
                y_window = y_window.to(device)
                predictions = model.get_prediction(x_window)
                anomaly_score = torch.nn.functional.mse_loss(predictions, y_window, reduction="none").sum(dim=0, keepdim=True)
                all_score = anomaly_score if all_score is None else all_score + anomaly_score
                score_count += y_window.shape[0]

        all_score = all_score / max(score_count, 1)
        all_score = all_score.squeeze(-1).cpu()
        A_list = model.causal_learner.get_last_graph()
        if A_list.dim() == 4:
            A_list = A_list.mean(dim=0)
        ans, _, _ = scorer.get_root_cause_by_upstream_adjustment(all_score, A_list, labels, beta=0.5)
        return unique_ranked_services(ans), ""
    except Exception as exc:
        return [], f"{type(exc).__name__}: {exc}"


def run_fold(args) -> None:
    torch.manual_seed(args.seed)
    np.random.seed(args.seed)
    device = torch.device("cuda" if args.gpu and torch.cuda.is_available() else "cpu")
    print(f"[lagrca] device={device}", flush=True)

    fold_dir = Path(args.chunk_dir)
    meta = json.loads((fold_dir / "metadata.json").read_text(encoding="utf-8"))
    services = list(meta["services"])
    metrics = list(meta["metrics"])
    args.services = services
    args.topk = max(max(args.k_values), len(services))

    train_chunks = load_pickle(fold_dir / "chunk_train.pkl")
    test_chunks = load_pickle(fold_dir / "chunk_test.pkl")
    if args.max_cases is not None:
        test_chunks = dict(list(test_chunks.items())[: args.max_cases])

    normal_df = build_normal_frame(
        train_chunks,
        services,
        metrics,
        normal_steps=args.normal_steps,
        row_stride=args.normal_row_stride,
        max_train_rows=args.max_train_rows,
    )
    norm_mean, norm_std = fit_normalizer(normal_df)
    normal_df = apply_normalizer(normal_df, norm_mean, norm_std)
    adj = build_adj(services) if args.adj_mode == "recshop" else None

    model, scorer, config, DataProcessor, TimeWindowDataset = train_model(Path(args.lagrca_root).resolve(), normal_df, adj, args, device)
    if args.inference_threads is not None:
        torch.set_num_threads(args.inference_threads)

    rows: list[dict[str, Any]] = []
    predictions: list[dict[str, Any]] = []
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    for idx, (sample_id, item) in enumerate(test_chunks.items(), start=1):
        start = time.time()
        truth_services = list(item.get("truth_services") or [])
        case_df = metrics_to_frame(np.asarray(item["metrics"], dtype=np.float32), services, metrics)
        case_df = apply_normalizer(case_df, norm_mean, norm_std)
        ranked_services, error = rank_case(
            case_df,
            truth_services,
            model,
            scorer,
            config,
            DataProcessor,
            TimeWindowDataset,
            args,
            device,
        )
        elapsed = time.time() - start
        metric_row = score_ranking(ranked_services, truth_services, args.k_values)
        root_count = len(unique_ranked_services(truth_services))
        row = {
            "method": "lagrca",
            "sample_id": sample_id,
            "root_count": root_count,
            "truth_services": "|".join(unique_ranked_services(truth_services)),
            "pred_services": "|".join(ranked_services[: max(args.k_values)]),
            "answer_type": "multi_root" if root_count >= 2 else "single_root",
            "fault_category": "",
            "composition_type": "",
            "interaction_pattern": "",
            "path_relation": "",
            "elapsed_sec": round(elapsed, 6),
            "error": error,
            **metric_row,
        }
        rows.append(row)
        predictions.append(
            {
                "sample_id": sample_id,
                "truth_services": truth_services,
                "ranking": [{"candidate": service, "score": float(len(ranked_services) - pos)} for pos, service in enumerate(ranked_services)],
                "elapsed_sec": elapsed,
                "error": error,
            }
        )
        write_csv(output_dir / "per_case.partial.csv", rows)
        write_json(output_dir / "predictions.partial.json", predictions)
        print(f"[lagrca {idx}/{len(test_chunks)}] {sample_id} top={'|'.join(ranked_services[:5])} error={error}", flush=True)

    summary = summarize(rows, args.k_values)
    write_csv(output_dir / "per_case.csv", rows)
    write_json(output_dir / "predictions.json", predictions)
    write_json(
        output_dir / "summary.json",
        {
            "method": "lagrca",
            "source": "LagRCA original model with MRCBench/Eadro fold chunks",
            "chunk_dir": str(fold_dir),
            "k_values": args.k_values,
            "epochs": args.epochs,
            "normal_steps": args.normal_steps,
            "adj_mode": args.adj_mode,
            "normal_row_stride": args.normal_row_stride,
            "max_train_rows": args.max_train_rows,
            "grad_clip": args.grad_clip,
            "inference_threads": args.inference_threads,
            "r_definition": "R = number of ground-truth root causes for each case",
            "summary": summary,
        },
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run LagRCA on MRCBench RecShop-195 Eadro fold chunks.")
    parser.add_argument("--lagrca-root", default="MRCBench/baselines_src/LagRCA")
    parser.add_argument("--chunk-dir", required=True)
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--epochs", type=int, default=3)
    parser.add_argument("--batch-size", type=int, default=16)
    parser.add_argument("--test-batch-size", type=int, default=16)
    parser.add_argument("--lr", type=float, default=0.001)
    parser.add_argument("--window-size", type=int, default=10)
    parser.add_argument("--stride", type=int, default=1)
    parser.add_argument("--hidden-dim", type=int, default=64)
    parser.add_argument("--grad-clip", type=float, default=1.0)
    parser.add_argument("--normal-steps", type=int, default=120)
    parser.add_argument("--normal-row-stride", type=int, default=4)
    parser.add_argument("--max-train-rows", type=int, default=2000)
    parser.add_argument("--adj-mode", choices=["full", "recshop"], default="full")
    parser.add_argument("--max-cases", type=int, default=None)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--gpu", action="store_true")
    parser.add_argument("--inference-threads", type=int, default=None)
    parser.add_argument("--k", default="1,3,5")
    args = parser.parse_args()
    args.k_values = parse_k_values(args.k)
    run_fold(args)


if __name__ == "__main__":
    main()
