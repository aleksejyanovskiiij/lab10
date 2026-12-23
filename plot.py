"""Графики по всему университету, уровням обучения и направлениям подготовки."""

import argparse
import json
import re
import textwrap
from collections import Counter
from pathlib import Path
from urllib.parse import quote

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
LEVEL_LABELS = {
    "бакалавр": ("bachelor", "Бакалавриат"),
    "магистр": ("master", "Магистратура"),
    "аспирант": ("postgraduate", "Аспирантура"),
    "специалист": ("specialist", "Специалитет"),
    None: ("unspecified", "Уровень обучения не указан"),
}
MIN_EXAM_GROUP = 100


def make_plot(data, output, *, title=None, years=None):
    totals = {row["year"]: row["n"] for row in data["enrollment_summary"]}
    if years is None:
        years = sorted(totals)
    fig, axes = plt.subplots(3, 1, figsize=(9.2, 10.1), layout="constrained")
    fig.patch.set_facecolor("#fafbfd")
    if title is not None:
        fig.suptitle(textwrap.fill(title, width=52), fontsize=16, parse_math=False)

    for ax in axes:
        ax.set_facecolor("#fafbfd")
        ax.set_xticks(years)
        if years:
            ax.set_xlim(years[0] - .45, years[-1] + .45)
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
        shares = [
            100 * distribution.get((year, code), 0) / totals[year] if year in totals else float("nan")
            for year in years
        ]
        axes[0].bar(years, shares, bottom=bottom, color=color, label=label, width=.63)
        bottom = [base + share for base, share in zip(bottom, shares)]
    axes[0].set_title("Распределение средних баллов текущего контроля", loc="left")
    axes[0].legend(ncol=3, loc="upper center", bbox_to_anchor=(.5, -.11), frameon=False)
    if not totals:
        axes[0].text(.5, .5, "Нет связок за выбранные годы", transform=axes[0].transAxes, ha="center")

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
    if not any(year in years and kind in ("Assignment", "Quiz", None) for year, kind in coverage):
        axes[1].text(.5, .5, "Нет событий выбранных типов", transform=axes[1].transAxes, ha="center")

    association = {(row["year"], row["band"]): row for row in data["mark_association"]["current_mean"]}
    for band, label, color in (
        ("low", "Текущий балл <50%", "#ad6140"),
        ("middle", "50–<80%", "#42618b"),
        ("high", "≥80%", "#527663"),
    ):
        rates = [
            100 * row["mark2"] / row["n"]
            if (row := association.get((year, band))) and row["n"] >= MIN_EXAM_GROUP else float("nan")
            for year in years
        ]
        axes[2].plot(years, rates, "o-", color=color, label=label, linewidth=2)
    axes[2].set_title("Доля итоговых оценок 2 в экзаменационных журналах", loc="left")
    axes[2].legend(loc="upper center", bbox_to_anchor=(.5, -.11), ncol=3, frameon=False)
    if not any(year in years and row["n"] >= MIN_EXAM_GROUP for (year, _), row in association.items()):
        axes[2].text(.5, .5, f"Нет групп с {MIN_EXAM_GROUP} связками и более",
                     transform=axes[2].transAxes, ha="center")
    fig.savefig(output, dpi=168)
    plt.close(fig)


def plot_directions(groups, directory, years):
    directory.mkdir(parents=True, exist_ok=True)
    catalog = [
        "# Графики по направлениям подготовки",
        "",
        "По ссылке в коде направления открывается рисунок с тремя графиками. "
        "Последний столбец показывает число точек на графике итоговых оценок 2. "
        f"Для каждой точки требуется не менее {MIN_EXAM_GROUP} экзаменационных связок "
        "за год в одном диапазоне текущего балла.",
        "",
        "| Код | Направление | События | Связки | Точки на третьем графике |",
        "|---|---|---:|---:|---:|",
    ]
    occurrences = Counter()
    for group in groups:
        code = group["direction_code"] or "Без кода"
        name = group["direction_name"] or "Название не указано"
        # У одного кода могут быть разные названия. Каждая пара получает свой файл.
        stem = code if re.fullmatch(r"\d{2}\.\d{2}\.\d{2}", code) else "other"
        occurrences[stem] += 1
        suffix = f"-{occurrences[stem]}" if occurrences[stem] > 1 else ""
        filename = f"{stem}{suffix}.png"
        make_plot(group, directory / filename, title=f"{code} · {name}", years=years)

        events = sum(row["n"] for row in group["date_by_type"])
        enrollments = sum(row["n"] for row in group["enrollment_summary"])
        points = sum(
            row["n"] >= MIN_EXAM_GROUP and row["year"] in years
            for row in group["mark_association"]["current_mean"]
        )
        label = " ".join(name.split()).replace("|", r"\|")
        catalog.append(f"| [{code}]({filename}) | {label} | {events} | {enrollments} | {points} |")
    (directory / "index.md").write_text("\n".join(catalog) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metrics", type=Path, default=Path("results/audit.json"))
    parser.add_argument("--output", type=Path, default=Path("results/analysis.png"))
    parser.add_argument("--groups-dir", type=Path, help="Каталог графиков по уровням обучения")
    parser.add_argument("--directions-dir", type=Path, help="Каталог графиков по направлениям подготовки")
    args = parser.parse_args()
    with args.metrics.open(encoding="utf-8") as handle:
        data = json.load(handle)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    make_plot(data, args.output)

    years = sorted(row["year"] for row in data["enrollment_summary"])
    groups = data.get("by_level", [])
    if groups:
        directory = args.groups_dir or args.output.parent / "by-level"
        directory.mkdir(parents=True, exist_ok=True)
        for group in groups:
            level = group["level"]
            if level in LEVEL_LABELS:
                filename, title = LEVEL_LABELS[level]
            else:
                filename, title = f"level-{quote(level, safe='')}", level
            make_plot(group, directory / f"{filename}.png", title=title, years=years)
    if data.get("by_direction"):
        directory = args.directions_dir or args.output.parent / "by-direction"
        plot_directions(data["by_direction"], directory, years)


if __name__ == "__main__":
    main()
