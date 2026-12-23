"""Аудит и агрегирование сжатых CSV с помощью стандартной библиотеки Python."""

import argparse
import csv
import gzip
import json
import os
import tempfile
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from contextlib import ExitStack
from dataclasses import dataclass, field
from itertools import chain
from multiprocessing import get_context
from pathlib import Path
from zlib import crc32

from prepare import COLUMNS, EVENT_HEADER

CURRENT = "Текущий контроль"
MARKS = {2, 3, 4, 5}
ID_SHARDS = 16
ENROLLMENT_HEADER = """
year term journal_id student_id subject direction study_form level check_type
event_rows dated_rows current_rows current_valid current_dated current_zero
current_mean current_positive_mean recorded_marks distinct_marks final_mark
distinct_attestation_marks direction_name
""".split()
EXAMPLE_NAMES = """
date_sentinel date_before_year date_after_next_year date_invalid empty_grade_type zero_grade
above_max above_max_nonbonus negative nonpositive_max rating_out_of_range enroll_score_zero
year_disagreement outer_whitespace exact_duplicate
""".split()
QUALITY_FLAGS = """
outer_whitespace_rows bad_year bad_term bad_requested_year year_disagreement
journal_disagreement outside_period outside_enrollment grade_negative max_nonpositive
above_max bad_grade bad_grade_max bad_weight negative_weight zero_weight bad_enroll_score
zero_enroll_score zero_course_edu_id bad_mark bad_attestation_mark rating_outside_100
att_rating_outside_100 att_fields_disagree event_fields_disagree date_before_year
date_after_next_year
""".split()


def optional(value, convert):
    return convert(value) if value != "" else None


def ratio(a, b):
    return a / b if b else None


def mean_for_bands(total, count):
    # Одинаковые математические значения у порога должны попадать в одну группу.
    return round(total / count, 12) if count else None


def extend_range(bounds, key, value):
    if value is not None:
        low, high = bounds.get(key, (value, value))
        bounds[key] = (min(low, value), max(high, value))


@dataclass(slots=True)
class Period:
    events: int = 0
    dated: int = 0
    normalized: int = 0
    zero: int = 0
    total: float = 0
    students: set = field(default_factory=set)
    journals: set = field(default_factory=set)

    def update(self, student, journal, dated, grade_ratio):
        self.events += 1
        self.dated += dated
        if grade_ratio is not None:
            self.normalized += 1
            self.zero += grade_ratio == 0
            self.total += grade_ratio
        if student:
            self.students.add(student)
        if journal:
            self.journals.add(journal)

    def merge(self, other):
        self.events += other.events
        self.dated += other.dated
        self.normalized += other.normalized
        self.zero += other.zero
        self.total += other.total
        self.students.update(other.students)
        self.journals.update(other.journals)


@dataclass(slots=True)
class Enrollment:
    dimensions: tuple
    event_rows: int = 0
    dated_rows: int = 0
    current_rows: int = 0
    current_valid: int = 0
    current_dated: int = 0
    current_zero: int = 0
    current_sum: float = 0
    recorded_marks: int = 0
    valid_marks: int = 0
    marks: dict = field(default_factory=dict)
    attestation_marks: set = field(default_factory=set)

    def update(self, dimensions, dated, current, grade_ratio, mark_raw, mark, att_mark, source_row):
        self.dimensions = tuple(a if a == b else None for a, b in zip(self.dimensions, dimensions))
        self.event_rows += 1
        self.dated_rows += dated
        self.current_rows += current
        if current and grade_ratio is not None:
            self.current_valid += 1
            self.current_dated += dated
            self.current_zero += grade_ratio == 0
            self.current_sum += grade_ratio
        self.recorded_marks += bool(mark_raw)
        self.valid_marks += mark in MARKS
        if mark is not None:
            self.marks.setdefault(mark, source_row)
        if att_mark is not None:
            self.attestation_marks.add(att_mark)

    def row(self, key):
        final_mark = next(iter(self.marks)) if len(self.marks) == 1 and self.valid_marks == self.recorded_marks else None
        return (
            *key, *self.dimensions[:-1], self.event_rows, self.dated_rows, self.current_rows,
            self.current_valid, self.current_dated, self.current_zero,
            mean_for_bands(self.current_sum, self.current_valid),
            mean_for_bands(self.current_sum, self.current_valid - self.current_zero),
            self.recorded_marks, len(self.marks), final_mark, len(self.attestation_marks), self.dimensions[-1],
        )


@dataclass(slots=True)
class Repetition:
    first: int
    values: tuple
    n: int = 1
    conflict: bool = False

    def merge(self, other):
        self.n += other.n
        self.first = min(self.first, other.first)
        differs = any(a is not None and b is not None and a != b for a, b in zip(self.values, other.values))
        self.conflict = self.conflict or other.conflict or differs
        self.values = tuple(b if a is None else a for a, b in zip(self.values, other.values))


def update_repetition(mapping, key, source_row, values):
    repeat = mapping.get(key)
    new = Repetition(source_row, values)
    if repeat is None:
        mapping[key] = new
    else:
        repeat.merge(new)
    return repeat


def update_key_stats(stats, group):
    if group.n < 2:
        return
    stats["groups"] += 1
    stats["rows"] += group.n
    stats["excess"] += group.n - 1
    stats["max_size"] = max(stats["max_size"], group.n)
    if group.conflict:
        stats["conflicting_groups"] += 1
        stats["first_conflicting_row"] = min(stats.get("first_conflicting_row", group.first), group.first)


def summarize_repetitions(groups):
    counts = Counter()
    for group in groups:
        update_key_stats(counts, group)
    return counts


def merge_key_stats(parts):
    result = dict.fromkeys(("groups", "rows", "excess", "conflicting_groups"), 0)
    maximum, first = None, None
    for part in parts:
        for key in result:
            result[key] += part[key]
        if part["max_size"]:
            maximum = max(maximum or 0, part["max_size"])
        if part["first_conflicting_row"]:
            first = min(first or part["first_conflicting_row"], part["first_conflicting_row"])
    return {**result, "first_conflicting_row": first, "max_size": maximum}


def group_keys(level, code, name):
    """Два независимых разреза для каждой строки события и каждой связки."""
    return ("by_level", level.strip().casefold() or None), ("by_direction", code or None, name or None)


class PartAudit:
    def __init__(self):
        self.quality = Counter()
        self.bounds = {}
        self.dates, self.grade_states, self.scales = Counter(), Counter(), Counter()
        self.periods = defaultdict(Period)
        self.date_by_type, self.dated_by_type = Counter(), Counter()
        self.group_events, self.group_dated = Counter(), Counter()
        self.examples = defaultdict(list)
        self.ids = defaultdict(set)
        self.attestations = {}
        self.events = {}
        self.event_examples = {}
        self.enrollments = {}
        self.n_duplicates = 0

    def example(self, kind, source_row, **fields):
        if len(self.examples[kind]) < 2:
            self.examples[kind].append({"source_row": source_row, **fields})

    def add(self, line, id_writers):
        source_row = int(line[0])
        if line[1]:
            self.n_duplicates += 1
            self.example("exact_duplicate", source_row, kept_source_row=int(line[1]))
            return

        raw, typed = line[2:2 + len(COLUMNS)], line[2 + len(COLUMNS):]
        (
            date, event_number, event_name, event_type, grade, maximum, grade_type,
            record_id, student, weight, journal, enroll, _, _, _, _, mark, rating,
            attestation, att_mark, att_rating, check_type, course_id, _,
            direction, direction_name, group, journal_copy, _, level, form, subject, term, year,
            requested, _,
        ) = raw
        at, date_state, g, gmax, grade_state, gr, w, entry, m, r, am, ar, _, t, y, ry = typed
        g, gmax, gr, w, entry, r, ar = (optional(value, float) for value in (g, gmax, gr, w, entry, r, ar))
        m, am, t, y, ry = (optional(value, int) for value in (m, am, t, y, ry))
        dated = bool(at)
        if (grade_state == "in_range") != (gr is not None) or (gr is not None and not 0 <= gr <= 1):
            raise ValueError(f"Недопустимый статус нормирования: запись {source_row}")
        if (date_state == "parsed") != dated:
            raise ValueError(f"Недопустимый статус даты: запись {source_row}")
        in_period = y is not None and 2018 <= y <= 2022 and t in (1, 2)
        eligible = in_period and bool(journal and student)
        calendar_year = int(at[:4]) if dated else None
        before = dated and y is not None and calendar_year < y
        after = dated and y is not None and calendar_year > y + 1
        outside_rating = bool(rating) and (r is None or not 0 <= r <= 100)

        self.quality["records"] += 1
        self.quality.update(name for name, value in zip(COLUMNS, raw) if not value)
        flags = (
            any(value != value.strip(" \t\r\n") for value in raw),
            bool(year) and y is None, bool(term) and t is None, bool(requested) and ry is None,
            y != ry, journal != journal_copy, not in_period, not eligible,
            g is not None and g < 0, gmax is not None and gmax <= 0,
            g is not None and gmax is not None and g > gmax,
            bool(grade) and g is None, bool(maximum) and gmax is None, bool(weight) and w is None,
            w is not None and w < 0, w == 0, bool(enroll) and entry is None,
            entry == 0, course_id == "0", bool(mark) and m not in MARKS,
            bool(att_mark) and am not in MARKS, outside_rating,
            bool(att_rating) and (ar is None or not 0 <= ar <= 100),
            bool(attestation) != bool(att_mark) or bool(attestation) != bool(att_rating),
            bool(event_number) != bool(event_type), before, after,
        )
        self.quality.update(flag for flag, present in zip(QUALITY_FLAGS, flags) if present)
        for key, value in (("date", at or None), ("grade", g), ("max", gmax), ("weight", w), ("rating", r)):
            extend_range(self.bounds, key, value)

        self.dates[year or None, date_state] += 1
        self.grade_states[grade_state, grade_type or None] += 1
        self.scales[gmax] += 1
        self.periods[y, t].update(student, journal, dated, gr)
        self.date_by_type[y, event_type or None] += 1
        self.dated_by_type[y, event_type or None] += dated
        for group_key in group_keys(level, direction, direction_name):
            event_key = (group_key, y, event_type or None)
            self.group_events[event_key] += 1
            self.group_dated[event_key] += dated
        for key, value in (
            ("students", student), ("journals", journal), ("groups", group),
            ("subjects", subject), ("directions", direction), ("attestations", attestation),
            ("electronic_events", event_number),
        ):
            if value:
                self.ids[key].add(value)

        if record_id:
            bucket = crc32(record_id.encode()) % ID_SHARDS
            id_writers[bucket].writerow((record_id, source_row, student, journal, g))
        if attestation:
            update_repetition(self.attestations, attestation, source_row, (student or None, journal or None, am))
        if eligible:
            key = y, t, journal, student
            dimensions = tuple(value or None for value in (subject, direction, form, level, check_type, direction_name))
            enrollment = self.enrollments.get(key)
            if enrollment is None:
                enrollment = self.enrollments[key] = Enrollment(dimensions)
            enrollment.update(dimensions, dated, grade_type == CURRENT, gr, mark, m, am, source_row)
            if event_number:
                event_key = (*key, event_number)
                repeat = update_repetition(self.events, event_key, source_row, (g, gmax))
                if repeat is None:
                    self.event_examples[event_key] = []
                self.event_examples[event_key].append({
                    "source_row": source_row, "ElectronicEventNumber": event_number,
                    "Grade": grade or None, "GradeMax": maximum or None,
                    "Date": date or None, "GradeType": grade_type or None,
                })

        date_case = {"Date": date or None, "Year": year or None, "Term": term or None}
        if date_state in ("sentinel", "invalid"):
            self.example(f"date_{date_state}", source_row, **date_case)
        if before:
            self.example("date_before_year", source_row, **date_case)
        if after:
            self.example("date_after_next_year", source_row, **date_case)
        if not grade_type:
            self.example("empty_grade_type", source_row, ElectronicEventNumber=event_number or None,
                         EventType=event_type or None, Grade=grade or None, GradeMax=maximum or None)
        grade_case = {"Grade": grade or None, "GradeMax": maximum or None,
                      "GradeType": grade_type or None, "EventType": event_type or None}
        if gr == 0:
            self.example("zero_grade", source_row, **grade_case)
        if grade_state in ("above_max", "negative", "nonpositive_max"):
            self.example(grade_state, source_row, **grade_case)
        if grade_state == "above_max" and grade_type == CURRENT:
            self.example("above_max_nonbonus", source_row, **grade_case)
        if outside_rating and r is not None:
            self.example("rating_out_of_range", source_row, Rating=rating, Mark=mark or None, CheckType=check_type or None)
        if entry == 0:
            self.example("enroll_score_zero", source_row, EnrollScore=enroll, Speciality=level or None, StudyForm=form or None)
        if y != ry:
            self.example("year_disagreement", source_row, Year=year or None, RequestedYear=requested or None, Term=term or None)
        if event_name != event_name.strip(" \t\r\n"):
            self.example("outer_whitespace", source_row, EventName=event_name, EventType=event_type or None)


def audit_part(arguments):
    source, work = arguments
    token = source.name.removesuffix(".csv.gz")
    ids = [work / f"{token}-id-{i:02d}.csv" for i in range(ID_SHARDS)]
    summaries = work / f"{token}-enrollments.csv"
    audit = PartAudit()
    with ExitStack() as stack:
        writers = [
            csv.writer(stack.enter_context(path.open("w", encoding="utf-8", newline="")))
            for path in ids
        ]
        reader = csv.reader(stack.enter_context(gzip.open(source, "rt", encoding="utf-8", newline="")), strict=True)
        if next(reader, None) != EVENT_HEADER:
            raise ValueError(f"Неожиданный заголовок: {source}")
        last = 0
        for line in reader:
            if len(line) != len(EVENT_HEADER) or int(line[0]) <= last:
                raise ValueError(f"Неправильная запись в {source}: {line[:2]}")
            audit.add(line, writers)
            last = int(line[0])

    event_keys = summarize_repetitions(audit.events.values())
    if event_keys["conflicting_groups"]:
        first = event_keys["first_conflicting_row"]
        audit.examples["event_conflict"] = next(rows for rows in audit.event_examples.values() if rows[0]["source_row"] == first)[:20]
    mark_example = None
    with summaries.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        for key, enrollment in audit.enrollments.items():
            writer.writerow(enrollment.row(key))
            if len(enrollment.marks) > 1 and (mark_example is None or key < mark_example[0]):
                mark_example = key, enrollment.marks
    if mark_example:
        (year, term, _, _), marks = mark_example
        audit.examples["mark_conflict"] = [
            {"source_row": source_row, "year": year, "term": term, "mark_value": mark}
            for mark, source_row in sorted(marks.items())
        ]
    audit.enrollments.clear()
    audit.event_examples.clear()
    audit.events.clear()
    return audit, ids, summaries, event_keys


def id_repetitions(paths):
    """Проверить Id глобально, в том числе при повторе между журналами."""
    groups = {}
    for path in paths:
        with path.open(encoding="utf-8", newline="") as stream:
            for identifier, source_row, student, journal, grade in csv.reader(stream):
                update_repetition(groups, identifier, int(source_row), (student or None, journal or None, optional(grade, float)))
    return summarize_repetitions(groups.values())


def order(value):
    """Пустые категории идут первыми."""
    return value is not None, value


@dataclass(slots=True)
class Average:
    n: int = 0
    total: float = 0

    def add(self, value):
        self.n += 1
        self.total += value

    @property
    def mean(self):
        return ratio(self.total, self.n)


class CohortAudit:
    def __init__(self):
        self.years = defaultdict(Counter)
        self.students = defaultdict(set)
        self.marks = Counter()
        self.distribution = Counter()
        self.overall = defaultdict(Average)
        self.strata = defaultdict(Average)
        self.associations = Counter()
        self.fails = Counter()
        self.group_totals = Counter()
        self.group_distribution = Counter()
        self.group_associations = Counter()
        self.group_fails = Counter()

    def add(self, row):
        (
            year, term, _, student, subject, direction, form, level, check_type,
            event_rows, dated_rows, _, current_valid, current_dated, current_zero,
            current_mean, positive_mean, recorded_marks, distinct_marks, final_mark, distinct_att, direction_name,
        ) = row
        year, term, event_rows, dated_rows, current_valid, current_dated, current_zero = map(
            int, (year, term, event_rows, dated_rows, current_valid, current_dated, current_zero)
        )
        recorded_marks, distinct_marks, distinct_att = map(int, (recorded_marks, distinct_marks, distinct_att))
        final_mark = optional(final_mark, int)
        mean, positive_mean = optional(current_mean, float), optional(positive_mean, float)
        counts = self.years[year]
        counts.update({
            "n": 1, "source_events": event_rows, "with_mark": final_mark is not None,
            "no_mark": recorded_marks == 0, "unresolved_mark": recorded_marks > 0 and final_mark is None,
            "conflicting_marks": distinct_marks > 1, "conflicting_att_marks": distinct_att > 1,
            "with_current": current_valid > 0, "with_three_current": current_valid >= 3,
            "with_three_dated_current": current_dated >= 3,
            "all_current_dated": current_valid > 0 and current_dated == current_valid,
            "none_dated": dated_rows == 0, "all_dated": dated_rows == event_rows,
            "current_and_mark": current_valid > 0 and final_mark is not None,
        })
        self.students[year].add(student)
        self.marks[year, check_type or None, final_mark] += 1

        if mean is None:
            band = "missing"
        elif mean == 0:
            band = "zero"
        elif mean < .5:
            band = "below_half"
        elif mean < .8:
            band = "half_to_80"
        elif mean < 1:
            band = "80_to_100"
        else:
            band = "full"
        self.distribution[year, band] += 1
        groups = group_keys(level, direction, direction_name)
        for group in groups:
            self.group_totals[group, year] += 1
            self.group_distribution[group, year, band] += 1

        dimensions = (subject, direction, form, level, check_type)
        for variant, value, n in (
            ("current_mean", mean, current_valid),
            ("current_positive_mean", positive_mean, current_valid - current_zero),
        ):
            if value is None:
                continue
            self.overall[variant, year].add(value)
            if all(dimensions):
                self.strata[variant, year, (term, *dimensions)].add(value)
            if check_type == "экзамен" and final_mark is not None and n >= 3:
                band = "low" if value < .5 else "high" if value >= .8 else "middle"
                self.associations[variant, year, band] += 1
                self.fails[variant, year, band] += final_mark == 2
                if variant == "current_mean":
                    for group in groups:
                        self.group_associations[group, year, band] += 1
                        self.group_fails[group, year, band] += final_mark == 2

    def group_metrics(self, events):
        groups = defaultdict(lambda: {
            "enrollment_summary": [], "grade_distribution": [], "date_by_type": [],
            "mark_association": {"current_mean": []},
        })

        def ordered(counter):
            # Сортируем внутри каждой группы по году и категории, включая пропуски.
            return sorted(counter.items(), key=lambda item: tuple(map(order, item[0][1:])))

        for (group, year), n in ordered(self.group_totals):
            groups[group]["enrollment_summary"].append({"year": year, "n": n})
        for (group, year, band), n in ordered(self.group_distribution):
            groups[group]["grade_distribution"].append({"year": year, "band": band, "n": n})
        for (group, year, kind), n in ordered(events.group_events):
            groups[group]["date_by_type"].append({
                "year": year, "event_type": kind, "n": n, "dated": events.group_dated[group, year, kind],
            })
        for (group, year, band), n in ordered(self.group_associations):
            groups[group]["mark_association"]["current_mean"].append({
                "year": year, "band": band, "n": n, "mark2": self.group_fails[group, year, band],
            })

        result = {"by_level": [], "by_direction": []}
        for key in sorted(groups, key=lambda group: tuple(map(order, group))):
            if key[0] == "by_level":
                labels = {"level": key[1]}
            else:
                labels = {"direction_code": key[1], "direction_name": key[2]}
            result[key[0]].append({**labels, **groups[key]})
        return result

    def comparison(self, first, last):
        result = {}
        for variant in ("current_mean", "current_positive_mean"):
            paired = []
            for (name, year, stratum), start in self.strata.items():
                if name != variant or year != first or start.n < 30:
                    continue
                end = self.strata.get((name, last, stratum))
                if end is not None and end.n >= 30:
                    paired.append((start, end))
            n_first = sum(a.n for a, _ in paired)
            n_last = sum(b.n for _, b in paired)
            weights = [min(a.n, b.n) for a, b in paired]
            result[variant] = {
                "overall": [
                    {"year": year, "n": avg.n, "score": avg.mean}
                    for year in (first, last) if (avg := self.overall.get((variant, year)))
                ],
                "matched": {
                    "strata": len(paired), "n_first": n_first or None, "n_last": n_last or None,
                    "raw_first": ratio(sum(a.total for a, _ in paired), n_first),
                    "raw_last": ratio(sum(b.total for _, b in paired), n_last),
                    "std_first": ratio(sum(w * a.mean for w, (a, _) in zip(weights, paired)), sum(weights)),
                    "std_last": ratio(sum(w * b.mean for w, (_, b) in zip(weights, paired)), sum(weights)),
                },
            }
        return result

    def metrics(self):
        years = sorted(self.years)
        substantial = [year for year in years if self.years[year]["with_current"] >= 1000]
        metrics = {
            "enrollment_summary": [
                {"year": year, **self.years[year],
                 "avg_events": self.years[year]["source_events"] / self.years[year]["n"]}
                for year in years
            ],
            "mark_distribution": [
                {"year": year, "check_type": check, "final_mark": mark, "n": n}
                for (year, check, mark), n in sorted(self.marks.items(), key=lambda item: tuple(map(order, item[0])))
            ],
            "student_year_overlap": [
                {"year": year, "students": len(students),
                 "also_in_previous_year": len(students & self.students.get(year - 1, set()))}
                for year, students in sorted(self.students.items())
            ],
            "grade_distribution": [
                {"year": year, "band": band, "n": n}
                for (year, band), n in sorted(self.distribution.items())
            ],
            "comparability": self.comparison(years[0], years[-1]) if len(years) > 1 else {},
            "mark_association": {
                variant: [
                    {"year": year, "band": band, "n": n, "mark2": self.fails[name, year, band]}
                    for (name, year, band), n in sorted(self.associations.items()) if name == variant
                ] for variant in ("current_mean", "current_positive_mean")
            },
        }
        if len(substantial) > 1 and (substantial[0], substantial[-1]) != (years[0], years[-1]):
            metrics["comparability_substantial"] = self.comparison(substantial[0], substantial[-1])
        return metrics


def merge_parts(manifest, results, cohort_path, pool):
    total = PartAudit()
    cohort = CohortAudit()
    id_paths = []
    repeated_events = []
    conflict_examples = {"event_conflict": [], "mark_conflict": []}
    with gzip.open(cohort_path, "wt", encoding="utf-8", newline="", compresslevel=1) as stream:
        writer = csv.writer(stream)
        writer.writerow(ENROLLMENT_HEADER)
        for index, (partial, ids, summaries, event_keys) in enumerate(results):
            part = manifest["parts"][index]
            if partial.n_duplicates != part["duplicates"] or partial.quality["records"] + partial.n_duplicates != part["records"]:
                raise ValueError(f"Численность части не совпала с описанием: {part['name']}")
            total.n_duplicates += partial.n_duplicates
            total.quality.update(partial.quality)
            for name in ("dates", "grade_states", "scales", "date_by_type", "dated_by_type", "group_events", "group_dated"):
                getattr(total, name).update(getattr(partial, name))
            for key, (low, high) in partial.bounds.items():
                extend_range(total.bounds, key, low)
                extend_range(total.bounds, key, high)
            for key, period in partial.periods.items():
                total.periods[key].merge(period)
            for key, values in partial.ids.items():
                total.ids[key].update(values)
            for key, group in partial.attestations.items():
                if key in total.attestations:
                    total.attestations[key].merge(group)
                else:
                    total.attestations[key] = group
            for key in EXAMPLE_NAMES:
                total.examples[key] = sorted(
                    chain(total.examples[key], partial.examples[key]), key=lambda r: r["source_row"]
                )[:2]
            for key, previous in conflict_examples.items():
                new = partial.examples.get(key)
                if new and (not previous or new[0]["source_row"] < previous[0]["source_row"]):
                    conflict_examples[key] = new
            repeated_events.append(event_keys)
            id_paths.append(ids)
            with summaries.open(encoding="utf-8", newline="") as part_stream:
                for row in csv.reader(part_stream):
                    cohort.add(row)
                    writer.writerow(row)
            if (index + 1) % 8 == 0 or index + 1 == len(manifest["parts"]):
                print(f"Проверено частей: {index + 1}/{len(manifest['parts'])}", flush=True)

    print("Сверка идентификаторов и объединение срезов", flush=True)
    by_id = merge_key_stats(pool.map(id_repetitions, zip(*id_paths)))
    quality = {key: total.quality[key] for key in ("records", *COLUMNS, *QUALITY_FLAGS)}
    for key in ("date", "grade", "max", "weight", "rating"):
        quality[f"min_{key}"], quality[f"max_{key}"] = total.bounds.get(key, (None, None))
    result = {
        "source": manifest["source"], "quality": quality, "n_duplicates": total.n_duplicates,
        "dates": [
            {"Year": year, "date_state": state, "n": n}
            for (year, state), n in sorted(total.dates.items(), key=lambda item: (order(item[0][0]), item[0][1]))
        ],
        "grade_states": [
            {"grade_state": state, "GradeType": grade, "n": n}
            for (state, grade), n in sorted(total.grade_states.items(), key=lambda item: (item[0][0], -item[1], order(item[0][1])))
        ],
        "periods": [
            {"year": year, "term": term, "events": p.events, "students": len(p.students),
             "journals": len(p.journals), "dated": p.dated, "normalized": p.normalized,
             "zero": p.zero if p.normalized else None, "mean_ratio": ratio(p.total, p.normalized)}
            for (year, term), p in sorted(total.periods.items(), key=lambda item: tuple(map(order, item[0])))
        ],
        "scales": [
            {"maximum": maximum, "n": n}
            for maximum, n in sorted(total.scales.items(), key=lambda item: (-item[1], order(item[0])))[:12]
        ],
        "date_by_type": [
            {"year": year, "event_type": kind, "n": n, "dated": total.dated_by_type[year, kind]}
            for (year, kind), n in sorted(total.date_by_type.items(), key=lambda item: (order(item[0][0]), -item[1], order(item[0][1])))
        ],
        "identities": {key: len(total.ids[key]) for key in
                       ("students", "journals", "groups", "subjects", "directions", "attestations", "electronic_events")},
        "key_checks": {
            "id": by_id, "event_student": merge_key_stats(repeated_events),
            "attestation": merge_key_stats([summarize_repetitions(total.attestations.values())]),
        },
        "examples": {**total.examples, **conflict_examples},
        **cohort.group_metrics(total),
        **cohort.metrics(),
    }
    validate(result)
    return result


def validate(metrics):
    quality = metrics["quality"]
    enrollments = metrics["enrollment_summary"]
    events = quality["records"]
    counts = (
        events + metrics["n_duplicates"] == int(metrics["source"]["source_records"]),
        sum(p["events"] for p in metrics["periods"]) == events,
        sum(row["n"] for row in metrics["grade_states"]) == events,
        sum(row["n"] for row in metrics["dates"]) == events,
        sum(row["source_events"] for row in enrollments) + quality["outside_enrollment"] == events,
        all(row["n"] == row["with_mark"] + row["no_mark"] + row["unresolved_mark"] for row in enrollments),
    )
    if not all(counts):
        raise RuntimeError(f"Нарушена сверка данных: {counts}")
    for grouping in ("by_level", "by_direction"):
        validate_groups(metrics, grouping)


def validate_groups(metrics, grouping):
    groups = metrics[grouping]
    for field, key_fields, count_fields in (
        ("enrollment_summary", ("year",), ("n",)),
        ("grade_distribution", ("year", "band"), ("n",)),
        ("date_by_type", ("year", "event_type"), ("n", "dated")),
        ("mark_association", ("year", "band"), ("n", "mark2")),
    ):
        def summarize(rows):
            totals = Counter()
            for row in rows:
                key = tuple(row[name] for name in key_fields)
                for name in count_fields:
                    totals[key, name] += row[name]
            return totals

        if field == "mark_association":
            combined = chain.from_iterable(group[field]["current_mean"] for group in groups)
            overall = metrics[field]["current_mean"]
        else:
            combined = chain.from_iterable(group[field] for group in groups)
            overall = metrics[field]
        if summarize(combined) != summarize(overall):
            raise RuntimeError(f"Сумма по группам {grouping} расходится с общим срезом: {field}")


def run(prepared, output, metrics, jobs):
    manifest = json.loads((prepared / "manifest.json").read_text(encoding="utf-8"))
    sources = [prepared / part["name"] for part in manifest["parts"]]
    if len(set(sources)) != len(sources) or any(path.parent != prepared for path in sources):
        raise ValueError("Описание частей содержит повтор или неверный путь")
    output.parent.mkdir(parents=True, exist_ok=True)
    metrics.parent.mkdir(parents=True, exist_ok=True)
    with (
        tempfile.TemporaryDirectory(prefix=".analysis-", dir=output.parent) as work_dir,
        tempfile.TemporaryDirectory(prefix=".metrics-", dir=metrics.parent) as metrics_dir,
        ProcessPoolExecutor(max_workers=jobs, mp_context=get_context("spawn")) as pool,
    ):
        work = Path(work_dir)
        cohort_path = work / "enrollments.csv.gz"
        results = pool.map(audit_part, ((source, work) for source in sources))
        report = merge_parts(manifest, results, cohort_path, pool)
        report_path = Path(metrics_dir) / "audit.json"
        report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8")
        os.replace(cohort_path, output)
        os.replace(report_path, metrics)
    print(f"Агрегаты: {output}\nМетрики: {metrics}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepared", type=Path, default=Path("results/prepared"))
    parser.add_argument("--output", type=Path, default=Path("results/enrollments.csv.gz"))
    parser.add_argument("--metrics", type=Path, default=Path("results/audit.json"))
    parser.add_argument("--jobs", type=int, default=min(4, os.cpu_count() or 1))
    args = parser.parse_args()
    prepared, output, metrics = (path.resolve() for path in (args.prepared, args.output, args.metrics))
    if args.jobs < 1:
        parser.error("--jobs должен быть положительным")
    if output == metrics or any(path == prepared or prepared in path.parents for path in (output, metrics)):
        parser.error("Агрегаты и метрики должны иметь разные пути вне каталога подготовленных событий")
    run(prepared, output, metrics, args.jobs)


if __name__ == "__main__":
    main()
