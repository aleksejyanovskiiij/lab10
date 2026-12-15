"""Потоковая подготовка выгрузки журналов. Python 3.11+, стандартная библиотека."""

import argparse
import csv
import gzip
import hashlib
import json
import math
import os
import tempfile
from concurrent.futures import ProcessPoolExecutor
from contextlib import ExitStack
from datetime import datetime
from functools import lru_cache
from multiprocessing import get_context
from pathlib import Path
from zlib import crc32

COLUMNS = """
Date ElectronicEventNumber EventName EventType Grade GradeMax GradeType Id
StudentId Weight JournalId EnrollScore FinancialForm HasOlympParticipation
Sex Status Mark Rating Id_attestation Mark_attestation Rating_attestation
CheckType CourseEduId CourseNumber DirectionCode DirectionName GroupId Id_journal
IsPractice Speciality StudyForm SubjectName Term Year RequestedYear TeacherInfo
""".split()

SENTINEL = "01.01.0001 0:00:00"


def number(value):
    if not value:
        return None
    try:
        result = float(value)
    except ValueError:
        return None
    return result if math.isfinite(result) else None


def integer(value):
    value = number(value)
    if value is not None and value.is_integer() and abs(value) < 2**63:
        return int(value)
    return None


@lru_cache(maxsize=131_072)
def timestamp(value):
    if not value:
        return None, "missing"
    if value == SENTINEL:
        return None, "sentinel"
    try:
        return datetime.strptime(value, "%d.%m.%Y %H:%M:%S").isoformat(" "), "parsed"
    except ValueError:
        return None, "invalid"


def prepare_row(row):
    event_at, date_state = timestamp(row[0])
    grade, maximum = number(row[4]), number(row[5])
    if not row[4] or not row[5]:
        grade_state = "missing"
    elif grade is None or maximum is None:
        grade_state = "invalid_number"
    elif maximum <= 0:
        grade_state = "nonpositive_max"
    elif grade < 0:
        grade_state = "negative"
    elif grade > maximum:
        grade_state = "above_max"
    else:
        grade_state = "in_range"

    return (
        event_at, date_state, grade, maximum, grade_state,
        grade / maximum if grade_state == "in_range" else None,
        number(row[9]), number(row[11]), integer(row[16]), number(row[17]),
        integer(row[19]), number(row[20]), integer(row[23]), integer(row[32]),
        integer(row[33]), integer(row[34]),
    )


TYPED = """
event_at date_state grade_value grade_max_value grade_state grade_ratio
weight_value enroll_score_value mark_value rating_value attestation_mark_value
attestation_rating_value course_number_value term_value year_value requested_year_value
""".split()
EVENT_HEADER = ["source_row", "duplicate_of", *COLUMNS, *TYPED]
PARTITIONS = 64
JOURNAL_INDEX = COLUMNS.index("JournalId")


def partition_source(source, partitions):
    """Разложить записи по журналам: потенциальные точные повторы попадут вместе."""
    total = 0
    with ExitStack() as stack:
        writers = [
            csv.writer(stack.enter_context(path.open("w", encoding="utf-8", newline="")))
            for path in partitions
        ]
        stream = stack.enter_context(source.open(encoding="utf-8-sig", newline=""))
        reader = csv.reader(stream, strict=True)
        if next(reader, None) != COLUMNS:
            raise ValueError("CSV: неожиданный заголовок")
        for total, row in enumerate(reader, 1):
            if len(row) != len(COLUMNS) or any("\0" in value for value in row):
                raise ValueError(f"CSV-запись {total}: неверное количество полей или нулевой байт")
            bucket = crc32(row[JOURNAL_INDEX].encode()) % len(writers)
            writers[bucket].writerow((total, *row))
            if total % 1_000_000 == 0:
                print(f"Прочитано записей: {total:,}", flush=True)
    return total


def prepare_partition(paths):
    source, output = paths
    seen = {}
    counts = {"records": 0, "duplicates": 0}
    with source.open(encoding="utf-8", newline="") as stream, gzip.open(
        output, "wt", encoding="utf-8", newline="", compresslevel=1
    ) as compressed:
        writer = csv.writer(compressed)
        writer.writerow(EVENT_HEADER)
        for source_row, *raw in csv.reader(stream, strict=True):
            first = seen.setdefault(tuple(raw), source_row)
            duplicate_of = first if first != source_row else None
            writer.writerow((source_row, duplicate_of, *raw, *prepare_row(raw)))
            counts["records"] += 1
            counts["duplicates"] += duplicate_of is not None
    return {"name": output.name, **counts}


def run(source, output, jobs):
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists() and not output.is_dir():
        raise ValueError(f"Ожидался каталог: {output}")
    with tempfile.TemporaryDirectory(prefix=".prepare-", dir=output.parent) as work_dir:
        work = Path(work_dir)
        prepared = work / "prepared"
        prepared.mkdir()
        staging = [work / f"part-{i:02d}.csv" for i in range(PARTITIONS)]
        destinations = [prepared / f"events-{i:02d}.csv.gz" for i in range(PARTITIONS)]
        before = source.stat()
        total = partition_source(source, staging)
        if total == 0:
            raise ValueError("В исходном CSV нет записей")
        print("Типизация, поиск точных повторов и сжатие частей", flush=True)
        with ProcessPoolExecutor(max_workers=jobs, mp_context=get_context("spawn")) as pool:
            parts = list(pool.map(prepare_partition, zip(staging, destinations)))
        if sum(part["records"] for part in parts) != total:
            raise RuntimeError("Число записей в частях не совпало с числом записей CSV")
        with source.open("rb") as stream:
            checksum = hashlib.file_digest(stream, "sha256").hexdigest()
        after = source.stat()
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            raise RuntimeError("Входной CSV изменился во время подготовки")
        manifest = {
            "source": {
                "source_sha256": checksum, "source_records": str(total),
                "source_bytes": str(after.st_size),
            },
            "parts": parts,
        }
        (prepared / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        backup = work / "backup"
        if output.exists():
            if not (output / "manifest.json").is_file():
                raise ValueError(f"Каталог не похож на подготовленный набор: {output}")
            os.replace(output, backup)
        try:
            os.replace(prepared, output)
        except OSError:
            if backup.exists():
                os.replace(backup, output)
            raise
    print(f"Готово: {total:,} записей, {output}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path("dataset.csv"))
    parser.add_argument("--output", type=Path, default=Path("results/prepared"))
    parser.add_argument("--jobs", type=int, default=min(4, os.cpu_count() or 1))
    args = parser.parse_args()
    source, output = args.source.resolve(), args.output.resolve()
    if args.jobs < 1:
        parser.error("--jobs должен быть положительным")
    if source == output or output in source.parents:
        parser.error("Входной CSV должен находиться вне выходного каталога")
    run(source, output, args.jobs)


if __name__ == "__main__":
    main()
