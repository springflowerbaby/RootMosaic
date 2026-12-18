"""Optional rendering of the two panels from the regenerated Figure 5 data."""
import csv
from pathlib import Path
import json
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import PercentFormatter
from matplotlib.patches import Patch

ROOT = Path(__file__).resolve().parent
STEM = ROOT / "results/figure5"
DISPLAY_NAMES = json.loads((ROOT / "config/methods.json").read_text())
ORDER = ["baro", "tracerca", "microrank", "circa", "rcd", "dycause", "nezha",
         "e_diagnosis", "lagrca", "causelens", "diagfusion", "eadro"]
STYLE = [
    ("masking", -0.17, "#D55E00", "#8C3B00", "////", "MaskingRate@3"),
    ("enhancement", 0.17, "#009E73", "#00664B", "\\\\", "EnhancementRate@3"),
]

def main():
    with STEM.with_suffix(".csv").open(encoding="utf-8") as handle:
        records = list(csv.DictReader(handle))
    datasets = []
    ids = {v:k for k,v in DISPLAY_NAMES.items()}
    for ds in ("RM-TT","RM-RS"):
        rows = []
        for x in records:
            if x["dataset"] != ds:
                continue
            row = {"method":ids[x["method"]]}
            for k,m in (("masking","MaskingRate@3"),("enhancement","EnhancementRate@3")):
                row[k] = None if x[m]=="N/A" else float(x[m])
            rows.append(row)
        datasets.append((ds, rows, int(next(x["valid_pairs"] for x in records if x["dataset"]==ds))))
    plt.rcParams.update({
        "font.family": "serif", "font.serif": ["Times New Roman", "DejaVu Serif"],
        "font.size": 8.5, "axes.titlesize": 10, "axes.titleweight": "bold",
        "axes.labelsize": 9, "xtick.labelsize": 8, "ytick.labelsize": 8.5,
        "legend.fontsize": 9, "legend.frameon": False, "pdf.fonttype": 42,
        "ps.fonttype": 42, "axes.spines.top": False, "axes.spines.right": False,
        "axes.axisbelow": True, "hatch.linewidth": 0.6,
    })
    fig, axes = plt.subplots(1, 2, figsize=(7.0, 3.55), sharey=True)
    fig.subplots_adjust(left=0.155, right=0.98, bottom=0.145, top=0.82, wspace=0.16)
    for panel, (ax, (dataset, rows, q)) in enumerate(zip(axes, datasets)):
        by_method = {r["method"]: r for r in rows}
        for key, offset, color, edge, hatch, _ in STYLE:
            for y, method in enumerate(ORDER):
                value = by_method[method][key]
                if value is None:
                    ax.text(0.025, y + offset, "N/A", va="center", fontsize=8, color="#444444")
                elif value == 0:
                    ax.plot([0, 0], [y + offset - 0.12, y + offset + 0.12],
                            color=edge, linewidth=1.6, clip_on=False, zorder=3)
                else:
                    assert 0 <= value <= 1
                    ax.barh(y + offset, value, height=0.28, color=color, edgecolor=edge,
                            linewidth=0.35, hatch=hatch, zorder=2)
        ax.set_title(f"({chr(97 + panel)}) {dataset}", pad=7)
        ax.set_xlim(0, 1.015)
        ax.set_xticks([0, 0.25, 0.5, 0.75, 1])
        ax.xaxis.set_major_formatter(PercentFormatter(1, decimals=0))
        ax.set_yticks(range(len(ORDER)))
        ax.set_yticklabels([DISPLAY_NAMES[m] for m in ORDER])
        ax.set_ylim(len(ORDER) - 0.4, -0.6)
        ax.grid(axis="x", color="#DDDDDD", linewidth=0.5)
        ax.spines["left"].set_color("#AAAAAA")
        ax.spines["bottom"].set_color("#AAAAAA")
        ax.tick_params(axis="both", color="#888888", length=3)
        if panel:
            ax.tick_params(axis="y", left=False, labelleft=False)
    fig.legend(handles=[Patch(facecolor=color, edgecolor=edge, hatch=hatch, label=label)
                        for _, _, color, edge, hatch, label in STYLE],
               loc="upper center", bbox_to_anchor=(0.57, 0.99), ncol=2,
               columnspacing=2.0, handlelength=2.0)
    fig.text(0.565, 0.025, "Conditional rate", ha="center", fontsize=9)
    fig.canvas.draw()
    renderer = fig.canvas.get_renderer()
    for text in fig.findobj(matplotlib.text.Text):
        if text.get_visible() and text.get_text():
            box = text.get_window_extent(renderer)
            assert box.x0 >= -1 and box.y0 >= -1 and box.x1 <= fig.bbox.width + 1 and box.y1 <= fig.bbox.height + 1, text.get_text()
    for suffix in ("pdf", "svg", "png"):
        fig.savefig(STEM.with_suffix("." + suffix), dpi=300, facecolor="white")
    plt.close(fig)

if __name__ == "__main__":
    main()
