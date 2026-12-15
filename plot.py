"""Построение рисунка для отчёта из результатов analyze.py."""

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import PercentFormatter

BANDS = (
    ("zero", "0%", "#4e3773"),
    ("below_half", ">0 и <50%", "#42618b"),
    ("half_to_80", "50–<80%", "#367e90"),
    ("80_to_100", "80–<100%", "#219d8b"),
    ("full", "100%", "#89c380"),
    ("missing", "Без расчёта", "#dce1e7"),
)


def make_plot(data, output):
    totals = {row["year"]: row["n"] for row in data["enrollment_summary"]}
    years = sorted(totals)
    fig, axes = plt.subplots(3, 1, figsize=(9.2, 10.1), layout="constrained")
    fig.patch.set_facecolor("#fafbfd")

    for ax in axes:
        ax.set_facecolor("#fafbfd")
        ax.set_xticks(years)
        ax.set_ylim(-2, 102)
        ax.yaxis.set_major_formatter(PercentFormatter(100, decimals=0))
        ax.set_yticks(range(0, 101, 20))
        ax.spines[["top", "right", "left", "bottom"]].set_visible(False)
        ax.tick_params(length=0, colors="#243449")
        ax.grid(axis="y", color="#e2e7ee")
        ax.set_axisbelow(True)

    distribution = {(row["year"], row["band"]): row["n"] for row in data["grade_distribution"]}
    bottom = [0.0] * len(years)
    for code, label, color in BANDS:
        shares = [100 * distribution.get((year, code), 0) / totals[year] for year in years]
        axes[0].bar(years, shares, bottom=bottom, color=color, label=label, width=.63)
        bottom = [base + share for base, share in zip(bottom, shares)]
    axes[0].set_title("Распределение средних баллов текущего контроля", loc="left")
    axes[0].legend(ncol=3, loc="upper center", bbox_to_anchor=(.5, -.11), frameon=False)

    coverage = {(row["year"], row["event_type"]): row for row in data["date_by_type"]}
    for kind, label, color in (
        ("Assignment", "Assignment", "#42618b"),
        ("Quiz", "Quiz", "#ad6140"),
        (None, "Тип не указан", "#527663"),
    ):
        shares = [
            100 * row["dated"] / row["n"] if (row := coverage.get((year, kind))) else float("nan")
            for year in years
        ]
        axes[1].plot(years, shares, "o-", color=color, label=label, linewidth=2)
    axes[1].set_title("Доля строк, в которых удалось прочитать дату события", loc="left")
    axes[1].legend(loc="upper center", bbox_to_anchor=(.5, -.11), ncol=3, frameon=False)

    association = {(row["year"], row["band"]): row for row in data["mark_association"]["current_mean"]}
    for band, label, color in (
        ("low", "Текущий балл <50%", "#ad6140"),
        ("middle", "50–<80%", "#42618b"),
        ("high", "≥80%", "#527663"),
    ):
        rates = [
            100 * row["mark2"] / row["n"]
            if (row := association.get((year, band))) and row["n"] >= 100 else float("nan")
            for year in years
        ]
        axes[2].plot(years, rates, "o-", color=color, label=label, linewidth=2)
    axes[2].set_title("Доля итоговых оценок 2 в экзаменационных журналах", loc="left")
    axes[2].legend(loc="upper center", bbox_to_anchor=(.5, -.11), ncol=3, frameon=False)
    fig.savefig(output, dpi=168)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metrics", type=Path, default=Path("results/audit.json"))
    parser.add_argument("--output", type=Path, default=Path("results/analysis.png"))
    args = parser.parse_args()
    with args.metrics.open(encoding="utf-8") as handle:
        make_plot(json.load(handle), args.output)


if __name__ == "__main__":
    main()
