"""Drivers' current FIA Super Licence penalty points, from the extracted
stewards' decisions in extracted/<year>/<event>/*.json.

Writes penalty-points/penalty_points.json: one entry per driver who holds
points that have not expired yet, with each incident's points, expiry date
(incident date + 12 months), Grand Prix and reason. Also writes
penalty-points/validation.json: every decision that states the driver's
12-month total ("2 penalty points (total of 5 for the 12 month period)") is
checked against the running total computed from the decisions, so a missed
or misread decision shows up there.

Points come from the extracted `penalty_points` field, or from the decision
text when the extractor missed a number written as a word ("One penalty
point is imposed"). Suspension notices (they restate a total) award nothing;
points that a right-of-review decision orders removed are dropped; the same
decision extracted twice (a corrected copy, or an event folder renamed) is
counted once.

Standard library only. Both files are rewritten only when their content
changes, so a run without new decisions or expiries leaves the tree clean.

    uv run python penalty_points.py [--extracted-dir extracted]
        [--out-dir penalty-points] [--today YYYY-MM-DD]
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

WORD_NUMBERS = {
    "one": 1,
    "two": 2,
    "three": 3,
    "four": 4,
    "five": 5,
    "six": 6,
    "seven": 7,
    "eight": 8,
    "nine": 9,
    "ten": 10,
    "eleven": 11,
    "twelve": 12,
}
NUM = r"(\d+|" + "|".join(WORD_NUMBERS) + r")"

# "One penalty point is imposed", "2 penalty points are imposed / awarded".
IMPOSED = re.compile(NUM + r"\s+penalty\s+points?\s+(?:is|are|was|were)?\s*(?:imposed|awarded|added)", re.I)
# Decisions that say no point is given, so the text fallback must not count one.
NO_POINTS = re.compile(
    r"\bno\s+penalty\s+points?\b|not\s+(?:to\s+)?(?:apply|impose|issue)\s+(?:a|the|any)\s+penalty\s+points?",
    re.I,
)
# "(total of 5 for the 12 month period)", "making a total of 4 for the 12 month period".
STATED_TOTAL = re.compile(r"total\s+of\s+" + NUM + r"(?:\s+penalty\s+points?)?\s+for\s+the\s+12", re.I)
# Right of review: "the 2 penalty points imposed on the Driver of Car 55 are to be removed".
REMOVED = re.compile(
    NUM + r"\s+penalty\s+points?\s+imposed\s+on\s+the\s+driver\s+of\s+car\s+(\d+)\s+"
    r"(?:are|is)\s+to\s+be\s+(?:removed|rescinded|cancelled)",
    re.I,
)
TEXT_FIELDS = ("penalty", "decision", "reason", "fact")
MONTHS = ("January February March April May June July August September October November December").split()


def number(token: str) -> int:
    token = token.lower()
    return int(token) if token.isdigit() else WORD_NUMBERS[token]


def text_of(doc: dict) -> str:
    return " ".join(str(doc.get(field) or "") for field in TEXT_FIELDS)


def load(extracted: Path) -> list[dict]:
    docs = []
    for path in sorted(extracted.glob("[0-9][0-9][0-9][0-9]/*/*.json")):
        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if isinstance(doc, dict):
            doc["_path"] = path.relative_to(extracted).as_posix()
            doc["_year"] = int(path.parts[-3])
            docs.append(doc)
    return docs


def plus_one_year(day: dt.date) -> dt.date:
    try:
        return day.replace(year=day.year + 1)
    except ValueError:  # 29 February
        return day.replace(year=day.year + 1, day=28)


def us_date(day: dt.date) -> str:
    return f"{MONTHS[day.month - 1]} {day.day}, {day.year}"


def doc_number(doc: dict) -> int:
    value = str(doc.get("doc_number") or "")
    return int(value) if value.isdigit() else 0


def plain_title(doc: dict) -> str:
    """The decision title without "Corrected", "Infringement", "Car N" and the like."""
    title = str(doc.get("title") or "")
    title = re.sub(r"\b(corrected|v\d+)\b", " ", title, flags=re.I)
    title = re.sub(
        r"^\s*(?:(?:race|sprint|qualifying|sprint qualifying)\s+)?"
        r"(?:infringement|decision|offence)\s+car\s+\d+\s*",
        "",
        title.strip(),
        flags=re.I,
    )
    return re.sub(r"\s+", " ", title).strip()


def reason_of(doc: dict, drivers: dict[tuple[int, int], str]) -> str:
    """'Causing a collision with Carlos Sainz (Sprint)', like the old hand-written file."""
    reason = plain_title(doc).lower()
    if " with " not in reason:
        match = re.search(r"\bwith\s+car\s+(\d+)", str(doc.get("fact") or ""), re.I)
        if match:
            reason += f" with car {match.group(1)}"
    reason = re.sub(r"\s+(?:in|at)\s+turn\s+\d+.*$", "", reason)
    reason = re.sub(
        r"\bcar\s+(\d+)",
        lambda m: drivers.get((doc["_year"], int(m.group(1))), f"Car {m.group(1)}"),
        reason,
    )
    reason = reason[:1].upper() + reason[1:]
    if str(doc.get("session") or "").lower().startswith("sprint") and "sprint" not in reason.lower():
        reason += " (Sprint)"
    return reason


def build(docs: list[dict], today: dt.date) -> tuple[list[dict], dict]:
    # Car number -> driver per season, from every decision that names both.
    seen: dict[tuple[int, int], Counter] = defaultdict(Counter)
    for doc in docs:
        if doc.get("driver") and isinstance(doc.get("car_number"), int):
            seen[(doc["_year"], doc["car_number"])][doc["driver"]] += 1
    drivers = {key: names.most_common(1)[0][0] for key, names in seen.items()}

    incidents, removals, skipped = [], [], []
    for doc in docs:
        text = text_of(doc)
        for match in REMOVED.finditer(text):
            removals.append(
                dict(
                    year=doc["_year"],
                    event=doc.get("event_name"),
                    car=int(match.group(2)),
                    points=number(match.group(1)),
                    source=doc["_path"],
                )
            )
        path = doc["_path"]
        if "right-of-review" in path or "suspension" in path:
            continue
        points = doc.get("penalty_points")
        if not isinstance(points, int) or points <= 0:
            match = IMPOSED.search(text)
            points = number(match.group(1)) if match and not NO_POINTS.search(text) else 0
        if points <= 0:
            continue
        car = doc.get("car_number")
        driver = doc.get("driver") or (drivers.get((doc["_year"], car)) if isinstance(car, int) else None)
        try:
            day = dt.date.fromisoformat(str(doc.get("date")))
        except ValueError:
            day = None
        if not driver or day is None:
            skipped.append(dict(source=path, why="no driver" if not driver else "no date"))
            continue
        stated = STATED_TOTAL.search(text)
        incidents.append(
            dict(
                source=path,
                hash=doc.get("source_hash"),
                year=doc["_year"],
                event=doc.get("event_name") or path.split("/")[1].replace("-", " ").title(),
                date=day,
                doc=doc_number(doc),
                car=car,
                driver=driver,
                points=points,
                stated_total=number(stated.group(1)) if stated else None,
                title=plain_title(doc).lower(),
                reason=reason_of(doc, drivers),
            )
        )

    # The same decision twice: identical PDF, or a corrected / re-filed copy.
    unique, keys = [], set()
    for inc in sorted(incidents, key=lambda i: (i["date"], i["doc"], "corrected" not in i["source"], i["source"])):
        key_hash = ("hash", inc["hash"]) if inc["hash"] else None
        key_same = ("same", inc["date"], inc["car"], inc["driver"], inc["points"], inc["title"])
        if key_hash in keys or key_same in keys:
            continue
        keys.update(k for k in (key_hash, key_same) if k)
        unique.append(inc)

    rescinded = []
    for rem in removals:
        for inc in unique:
            if (inc["year"], inc["event"], inc["car"], inc["points"]) == (
                rem["year"],
                rem["event"],
                rem["car"],
                rem["points"],
            ) and "rescinded_by" not in inc:
                inc["rescinded_by"] = rem["source"]
                rescinded.append(dict(source=inc["source"], by=rem["source"]))
                break
    valid = [i for i in unique if "rescinded_by" not in i]

    # Check every stated 12-month total whose look-back the loaded years cover.
    first_year = min((d["_year"] for d in docs), default=today.year)
    checked, mismatches = 0, []
    order = lambda i: (i["date"], i["doc"])  # noqa: E731
    for inc in valid:
        if inc["stated_total"] is None or inc["date"] - dt.timedelta(days=365) < dt.date(first_year, 1, 1):
            continue
        start = inc["date"] - dt.timedelta(days=365)
        total = sum(
            j["points"]
            for j in valid
            if j["driver"] == inc["driver"]
            and start < j["date"]
            and (j["date"] < inc["date"] or (j["event"] == inc["event"] and order(j) <= order(inc)))
        )
        checked += 1
        if total != inc["stated_total"]:
            mismatches.append(
                dict(source=inc["source"], driver=inc["driver"], stated=inc["stated_total"], computed=total)
            )

    active: dict[str, list[dict]] = defaultdict(list)
    for inc in valid:
        expiry = plus_one_year(inc["date"])
        if expiry > today:
            active[inc["driver"]].append(
                dict(
                    points=inc["points"],
                    expiryDate=us_date(expiry),
                    grandPrix=f"{inc['year']} {inc['event']}",
                    reason=inc["reason"],
                    _day=inc["date"],
                )
            )
    table = []
    for driver, items in active.items():
        items.sort(key=lambda i: i["_day"])
        for item in items:
            del item["_day"]
        table.append(dict(driver=driver, totalPoints=sum(i["points"] for i in items), incidents=items))
    table.sort(key=lambda d: (-d["totalPoints"], d["driver"]))

    report = dict(
        decisionsWithPoints=len(incidents),
        duplicatesDropped=len(incidents) - len(unique),
        rescinded=rescinded,
        skipped=skipped,
        statedTotalsChecked=checked,
        statedTotalMismatches=mismatches,
        loadedYears=sorted({d["_year"] for d in docs}),
    )
    return table, report


def write_if_changed(path: Path, data: object) -> bool:
    text = json.dumps(data, ensure_ascii=False, indent=2) + "\n"
    if path.exists() and path.read_text(encoding="utf-8") == text:
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--extracted-dir", type=Path, default=Path("extracted"))
    parser.add_argument("--out-dir", type=Path, default=Path("penalty-points"))
    parser.add_argument("--today", type=dt.date.fromisoformat, default=dt.datetime.now(dt.UTC).date())
    args = parser.parse_args()

    docs = load(args.extracted_dir)
    if not docs:
        print(f"no extracted decisions under {args.extracted_dir}; nothing written", file=sys.stderr)
        return 1
    table, report = build(docs, args.today)
    wrote = write_if_changed(args.out_dir / "penalty_points.json", table)
    write_if_changed(args.out_dir / "validation.json", report)
    print(
        f"penalty points: {len(table)} drivers, {sum(d['totalPoints'] for d in table)} active points "
        f"({'updated' if wrote else 'unchanged'}); stated totals checked {report['statedTotalsChecked']}, "
        f"mismatches {len(report['statedTotalMismatches'])}, rescinded {len(report['rescinded'])}, "
        f"skipped {len(report['skipped'])}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
