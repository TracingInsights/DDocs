"""The F1 penalties dashboard's decisions file (tif1ai /f1/penalties-dashboard/), generated from the extracted
stewards' decisions in extracted/<year>/<event>/*.{json,md}, 2018 on.

Writes penalties/f1_penalties.json in the dashboard's shape ({metadata: {total_records, team_colors, lookups},
data: [...]}, compact, one row per decision and car, sorted by season, round, document number) and
penalties/validation.json (rows per season, each season's rounds, rows excluded and why, rows with a blank field,
what could not be parsed, the team check). Team colours come from the committed penalties/team_colors.json (hex
#RRGGBB; a team missing there is listed in validation.json). Both files are rewritten only when their content
changes, so a run without new decisions leaves the tree clean. Standard library only, no other repository's files.

Which documents count: files named "decision", "infringement" or "offence" (also "infringment", plurals, "doc-NN-",
"corrected-", "replacement-for-document-N-" and "correction-replaces-document-N-" prefixes) whose body has the "No /
Driver ... Competitor ... Session ... Fact ... Decision" block, a table of cars, or (one 2018 decision) a table of
the labels. 2018 file names are first brought to that form: "doc_8_-_2018_austrian_grand_prix_-_offence_-_car_55_…",
"2018_bahrain_grand_prix_2018_offence_-_…_-_doc_16" and "…_offence_-_car_33_gearbox30" (document number glued on)
become "offence-car-55-…"; the 2018 Australian GP's "acfrog…" export names count when the text is a decision. A
table or "18 - Lance Stroll, 11 - Sergio Perez" gives one row per car (a table row's own penalty wins). Left out:
summonses, deleted lap times (lists, and decisions whose only outcome is a deleted lap time), the multi-car SC2-SC1
times lists, protests, right-of-review and appeal decisions, schedule / procedure / permission-to-start / 107 %
decisions, and events that are not championship rounds. A corrected, updated or replacement copy replaces the copy
it corrects ("-1" / "-2" files are separate offences unless they share the document number or the text; a corrected
copy replaces only a decision of the same session, and "offence-car-99-correction-…" corrects "offence-car-99-…"), a
decision that names the document it reverses or replaces drops that document, and the same PDF filed twice counts
once. A penalty a right-of-review decision removes stays, noted "Penalty overturned by Right of Review"; a decision
about a team with no car named is a team row (no driver).

Rounds and Grands Prix: an event folder is a championship round unless its name says "test" or it holds no
classification, starting grid or stewards' decision (the cancelled 2020 Australian GP has only pre-event papers).
Each season's rounds are numbered in the order of the earliest document date (in that season) in each folder, the
real calendar order; a round DDocs has no folder for keeps its slot (MISSING_EVENTS: the 2021 Styrian GP), so the
later rounds keep their real numbers. The Grand Prix is a short name per folder (GP_NAMES), the same across years:
"Spain" is the Spanish GP wherever it is held (Madrid from 2026), "Barcelona" the Barcelona-Catalunya GP (2026 on).

Fields: driver from the season's car numbers; team in a short form ("Red Bull", "RB" for Racing Bulls / VCARB,
"Toro Rosso" for Red Bull Toro Rosso Honda, "Force India" for all of 2018, "Sauber" for Alfa Romeo Sauber in 2018)
from the competitor the decision names; session code (P1-P3, SQ, S, Q, R, Pre-Race); the allegation as one of
the categories (keyword rules over the title, the fact and the offence); the outcomes in a fixed order and
vocabulary (incl. "Penalty Lap", 2026 on, and "Community Service"); the fine in euros (the whole amount,
suspended part included), penalty points, time penalty seconds, grid places (behind every other car / back of
the grid = 19, a pit lane start = gpr "Pit Lane"); the other cars' drivers; the event's stewards (the panel most
often signed under its documents; a name's words are joined by no-break spaces in the text, names by plain
spaces); four fixed notes (Racing Incident, Recon. Laps, DSQ from Qualifying Classification, Penalty overturned
by Right of Review).

Rules for the cases the documents leave open:
1. Power unit elements vs parc ferme: a decision about power unit elements is "New power unit element(s)", also
   when the parts were changed under parc ferme: its fact lists the elements used, or its title names a PU
   element, gearbox or exhaust (a title naming both counts as PU), or its title names neither and its fact does.
   Every other parc ferme breach is "Changes made under Parc Ferme" (2019: SECU / brake map parameters, setup,
   floor changes).
2. Pit lane: a pit lane decision that names another car (incident involving is not blank) is "Pit Lane Incident";
   every other is "Pit Lane Infringement" (white line, fast lane, equipment, personnel, pit exit light).
3. Practice start vs the Race Director's instructions: a practice start in the wrong place is "Practice Start
   Infringement", also when the decision cites the event notes or the pit lane rules; any other breach of the
   Race Director's instructions or event notes is "Failure to follow race director's instructions" (also passing
   the wrong side of a bollard on the track; at the pit entry it is a "Pit Lane Infringement"). Weighing and FIA
   scales decisions are "Technical Infringement" unless a rule above matched.
4. Session: from the decision's Session line, else the extracted field, else the title, else "Pre-Race" for
   media, parade and anthem duties. A few decisions (some power unit changes, team papers) give a time but no
   session: their session stays blank (listed in validation.json) rather than guessed from the clock.
5. Team: the competitor the decision names. Only when the event's entry list (a line that names the row's
   driver) gives the car a different team does the row take the driver's team from the season's other
   decisions (when the entry list agrees with it, else the entry list's team). A driver's season-long team alone
   never overrides the competitor line: drivers change seats during a season (validation.json teamCheck). An
   entry list line's team is the first team name in it, the longer name winning at the same place ("Red Bull
   Toro Rosso Honda" is Toro Rosso, not Red Bull).

    uv run python penalties_dashboard.py [--extracted-dir extracted] [--out-dir penalties] [--first-year 2018]
"""

from __future__ import annotations

import argparse
import difflib
import json
import re
import sys
import unicodedata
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
    "fifteen": 15,
    "twenty": 20,
    "thirty": 30,
}
NUM = r"(\d+|" + "|".join(WORD_NUMBERS) + r")"


def number(token: str) -> int:
    token = token.lower()
    return int(token) if token.isdigit() else WORD_NUMBERS[token]


# Event folder (accents folded) -> the Grand Prix's short name, as the hand-curated file wrote it; one name per
# Grand Prix across the years. New in 2026: "Barcelona" (the Barcelona-Catalunya GP); "Spain" stays the Spanish GP
# wherever it is held (Barcelona until 2025, Madrid from 2026). A folder missing here is listed in validation.json
# (unmappedEvents) and named from its folder ("portuguese-grand-prix" -> "Portuguese") until it is added.
GP_NAMES = {
    "abu-dhabi-grand-prix": "Abu Dhabi",
    "australian-grand-prix": "Australia",
    "austrian-grand-prix": "Austria",
    "azerbaijan-grand-prix": "Azerbaijan",
    "bahrain-grand-prix": "Bahrain",
    "barcelona-catalunya-grand-prix": "Barcelona",
    "belgian-grand-prix": "Belgium",
    "brazilian-grand-prix": "Brazil",
    "british-grand-prix": "Great Britain",
    "canadian-grand-prix": "Canada",
    "chinese-grand-prix": "China",
    "dutch-grand-prix": "Netherlands",
    "eifel-grand-prix": "Eifel",
    "emilia-romagna-grand-prix": "Imola",
    "formula-1-70th-anniversary-grand-prix": "Anniversary",
    "french-grand-prix": "France",
    "german-grand-prix": "Germany",
    "hungarian-grand-prix": "Hungary",
    "italian-grand-prix": "Italy",
    "japanese-grand-prix": "Japan",
    "las-vegas-grand-prix": "Las Vegas",
    "mexican-grand-prix": "Mexico",
    "mexico-city-grand-prix": "Mexico",
    "miami-grand-prix": "Miami",
    "monaco-grand-prix": "Monaco",
    "portuguese-grand-prix": "Portugal",
    "qatar-grand-prix": "Qatar",
    "russian-grand-prix": "Russia",
    "sakhir-grand-prix": "Sakhir",
    "sao-paulo-grand-prix": "Brazil",
    "saudi-arabia-grand-prix": "Saudi Arabia",
    "saudi-arabian-grand-prix": "Saudi Arabia",
    "singapore-grand-prix": "Singapore",
    "spanish-grand-prix": "Spain",
    "styrian-grand-prix": "Styria",
    "turkish-grand-prix": "Turkey",
    "tuscan-grand-prix": "Tuscany",
    "united-states-grand-prix": "United States",
}
# Championship rounds DDocs has no folder for (no documents were scraped): they keep their slot in the round order,
# so the later rounds keep their real numbers. Folder -> the date of the event's first documents.
MISSING_EVENTS = {2021: {"styrian-grand-prix": "2021-06-24"}}
# The dashboard's history starts in 2018 (the first season DDocs has decisions for).
FIRST_YEAR = 2018

# Entrant name -> curated short team, most specific first ("Aston Martin Red Bull Racing" is Red Bull,
# "Alfa Romeo F1 Team Stake" is Alfa Romeo, Racing Bulls is RB as in the curated 2025 rows). 2018-2019: "Red Bull
# Toro Rosso Honda" is Toro Rosso, "Alfa Romeo Sauber F1 Team" (2018) Sauber, and "Racing Point Force India F1 Team"
# (the 2018 entry from the Belgian GP on) Force India, the constructor's name for all of 2018.
TEAMS = (
    ("aston martin red bull", "Red Bull"),
    ("red bull toro rosso", "Toro Rosso"),
    ("racing point force india", "Force India"),
    ("force india", "Force India"),
    ("alfa romeo sauber", "Sauber"),
    ("racing bulls", "RB"),
    ("visa cash app rb", "RB"),
    ("vcarb", "RB"),
    ("alphatauri", "AlphaTauri"),
    ("toro rosso", "Toro Rosso"),
    ("red bull", "Red Bull"),
    ("aston martin", "Aston Martin"),
    ("racing point", "Racing Point"),
    ("alfa romeo", "Alfa Romeo"),
    ("sauber", "Sauber"),
    ("audi", "Audi"),
    ("cadillac", "Cadillac"),
    ("haas", "Haas"),
    ("williams", "Williams"),
    ("mclaren", "McLaren"),
    ("ferrari", "Ferrari"),
    ("mercedes", "Mercedes"),
    ("alpine", "Alpine"),
    ("renault", "Renault"),
)

DRIVER_ALIASES = {
    "andrea kimi antonelli": "Kimi Antonelli",
    "guanyu zhou": "Zhou Guanyu",
    "zhou guanyu": "Zhou Guanyu",
    "alex albon": "Alexander Albon",
    "nico hulkenberg": "Nico Hulkenberg",
    "carlos sainz jr": "Carlos Sainz",
    "carlos sainz jr.": "Carlos Sainz",
}

SESSIONS = (
    (r"sprint\s+(?:qualifying|shootout)|\bsq\d?\b", "SQ"),
    (r"reconnaissance|recon\b", "R"),
    (r"pre-?\s?race|before the race|starting grid|grid procedure|national anthem|drivers.? parade", "Pre-Race"),
    (r"sprint", "S"),
    (r"(?:free\s+)?practice\s*(?:session\s*)?(?:1|one)\b|\bfp1\b|\bp1\b", "P1"),
    (r"(?:free\s+)?practice\s*(?:session\s*)?(?:2|two)\b|\bfp2\b|\bp2\b", "P2"),
    (r"(?:free\s+)?practice\s*(?:session\s*)?(?:3|three)\b|\bfp3\b|\bp3\b", "P3"),
    (r"qualifying|\bq[123]\b", "Q"),
    (r"\brace\b|formation", "R"),
)
# Sessionless documents about media, fan and parade duties are "Pre-Race" in the curated file.
PRE_RACE_TOPICS = r"fan|media|parade|anthem|press conference|interview|drivers.? meeting|briefing|leaving the grid"

# Facts that decide the category whatever the title says.
FACT_ALLEGATIONS = (
    # A parc ferme breach that lists the power unit elements used is a PU penalty in most curated rows (20 of 31).
    (r"power unit elements? (?:have|has) been used|following power unit elements", "New power unit element(s)"),
    (r"released? (?:\w+ ){0,6}in an unsafe|unsafe release", "Unsafe Release"),
    (r"jewel", "Wearing of Jewelry"),
)
# (pattern, category): tried on the title, then on the fact + offence; first match wins. Learned from the
# 2020-2024 curated rows (2025 held out).
ALLEGATIONS = (
    (r"suspension from|12 penalty points|exceeding 12", "Exceeding 12 Penalty Points"),
    (r"accumulated \w+ reprimands|reprimands during", "Accumulated Reprimands"),
    # Rule 1: a decision about power unit elements is "New power unit element(s)" even when they were changed
    # under parc ferme; "Changes made under Parc Ferme" is every other parc ferme breach.
    (
        r"power unit element|\bpu elements?\b|new pu|energy store|control electronics|turbocharger|\bmgu|"
        r"internal combustion|exhaust|gearbox|\brncs?\b|es change",
        "New power unit element(s)",
    ),
    (r"parc ferm|perc ferm|park ferm", "Changes made under Parc Ferme"),
    (r"wing assembly|nose assembly", "Changes made under Parc Ferme"),
    # 2019: parc ferme changes named by the part or setting (SECU / brake map parameters, suspension setup, floor).
    (
        r"\bsecu\b|parameters|brake map|set-?up change|changes have been made to the set-?up|change of floor|"
        r"floor has been changed",
        "Changes made under Parc Ferme",
    ),
    (r"speed\w* in the pit|pit ?lane speed|exceeding the pit lane speed|speed limit in the pit", "Pit Lane Speeding"),
    (
        r"unsafe(?:ly)? release|released in an unsafe|release of a car in an unsafe|release from|"
        r"unsafe incident during a pit",
        "Unsafe Release",
    ),
    (
        r"track limits|without a justifiable reason|multiple times|leaving the track \w+ times",
        "Multiple Track Limits Violations",
    ),
    (r"re[- ]?join\w*\s+(?:the track\s+)?(?:in an\s+)?unsafe", "Leaving the Track and Rejoining Unsafely"),
    (r"forc\w+ (?:another (?:driver|car)|car \d+|\w+) off|crowd", "Forcing Another Car Off Track"),
    (r"gain\w* (?:a lasting |an )?advantage", "Leaving the Track and Gaining an Advantage"),
    (r"unsportsman|misconduct|physical contact", "Unsportsmanlike Behavior"),
    (r"unsafe act", "Unsafe Release"),
    (r"(?:start|grid) procedure", "Starting Grid Infringement"),
    (r"steering wheel", "Safety Procedure Infringement"),
    (r"opposite direction|wrong direction", "Dangerous Driving"),
    (
        r"fail\w* to serve|not serving|serv\w+ (?:a |the )?(?:time )?penalty|worked on[^.]{0,60}penalty",
        "Failure to Serve Penalty",
    ),
    (r"sc2 sc1|sc1 sc2|delta time", "Safety Car Infringement"),
    (r"practice start", "Practice Start Infringement"),
    (
        r"race director|rd instruction|rd event notes|instructions of|follow the instructions",
        "Failure to follow race director's instructions",
    ),
    (r"unnecessarily slow|driving slowly", "Driving Unnecessarily Slowly"),
    (r"imped|impend", "Impeding"),
    (r"pit lane incident|pit entry incident", "Pit Lane Incident"),
    (
        r"red light at pit exit|pit exit|pit entry|fast lane|equipment in pit|personnel in pit|leaving the pit lane|"
        r"pit lane infringement|pit stop|crossing the (?:white )?line",
        "Pit Lane Infringement",
    ),
    # Not passing the bollard as the Race Director's event notes say (2018 Spain, 2019 Canada); a pit entry
    # bollard is a pit lane infringement (the rule above).
    (r"bollard", "Failure to follow race director's instructions"),
    (r"double yellow|yellow flag|yellow", "Yellow Flag Infringement"),
    (r"blue flag", "Blue Flag Infringement"),
    (r"red flag|red light", "Red Flag Infringement"),
    (r"virtual safety car|\bvsc\b|safety car", "Safety Car Infringement"),
    (r"false start|moving before|moved prior|moved before|jump start", "False Start"),
    (r"aborted start", "Aborted Start Infringement"),
    (r"rolling start", "Rolling Start Infringement"),
    (r"restart", "Restart Infringement"),
    (r"start(?:ing)? (?:position|location)|out of position|grid position|starting grid", "Incorrect Starting Position"),
    (r"erratic|change of direction|moving under braking", "Driving Erratically"),
    (r"causing a collision|collision|colliding|contact", "Causing a Collision"),
    (r"unsafe condition", "Continuing in Unsafe Condition"),
    (r"dangerous", "Dangerous Driving"),
    (r"driver aids|clutch", "Technical Infringement"),
    (
        r"press conference language|language|swear|team radio comments|team radio communication$|"
        r"^team radio communications\b",
        "Language Infringement",
    ),
    # Overtaking on the formation lap (2018 Bahrain) is a start procedure breach, not a radio one.
    (r"overt\w+[^.]{0,30}formation lap", "Starting Grid Infringement"),
    (r"radio|formation lap", "Radio Communication"),
    (r"fan|media|parade|anthem|interview|press conference", "Media/Fan Activity Infringement"),
    (r"crossing the track|on foot|entered the track", "Crossing the Track w/o Permission"),
    (r"medical", "Refusal to Visit Medical Center"),
    (r"drivers.? meeting|drivers.? briefing", "Behavior During Drivers' Meeting"),
    (
        r"tyre pressure|technical|plank|skid|weight|fuel|wing|brake duct|legality|non-compliance|survival|"
        r"scrutineering|declaration|setup sheet|set-up sheet|deflection|dimension|safety belt|scooter|"
        r"physical assistance|weighbridge|drs|\bers\b|in gear|\bcds\b|covering|\bc\d+\.\d",
        "Technical Infringement",
    ),
    (r"tyre|tire|wheels not all fitted|all wheels fitted", "Tyre Procedure Infringement"),
    (r"pit lane|pit-lane|pitlane", "Pit Lane Infringement"),
    (r"leaving the track", "Leaving the Track and Gaining an Advantage"),
)
# Titles that only say where it happened ("Turn 2 incident", "Incident with car 23 in turn 2"): the fact decides
# first, and a collision is the fallback.
WEAK_WORDS = re.compile(
    r"\b(?:alleged(?:ly)?|incident|inicdent|with|between|and|cars?|turn|in|at|after|of|the|t\d+|p\d|sq\d|q\d|\d+)\b"
)


def weak_title(title: str) -> bool:
    if re.fullmatch(r"(?:alleged(?:ly)? )?leaving the track(?: (?:in|at) (?:turn|t) ?\d+)?", title):
        return True
    return re.search(r"incident|inicdent", title) is not None and not WEAK_WORDS.sub(" ", title).strip()


OUTCOME_ORDER = (
    "No Further Action",
    "DSQ",
    "Drive Through Penalty",
    "10 Second Stop and Go",
    "Time Penalty",
    "Grid Penalty",
    "Reprimand",
    "Warning",
    "Lap Time Deleted",
    "License Suspension",
    "Penalty Lap",
    "Community Service",
    "Fine",
    "Penalty Points",
)


def fold(text: str) -> str:
    """ASCII, single spaces."""
    text = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode()
    return re.sub(r"\s+", " ", text).strip()


def flat(md: str) -> str:
    md = md.replace("\xa0", " ")
    md = re.sub(r"[#*_|]+", " ", md)
    return re.sub(r"\s+", " ", md).strip()


def stem_of(stem: str, doc: dict) -> str:
    """The file name in the hyphenated form DDocs uses from 2019 on ("offence-car-55-pit-lane-speeding"). 2018
    names carry underscores and a document / event wrapper: "doc_8_-_2018_austrian_grand_prix_-_offence_-_car_55_…",
    "2018_bahrain_grand_prix_2018_offence_-_car_44_gearbox_-_doc_16" and "2018_monaco_grand_prix_-_offence_-_car_33_
    gearbox30" (the document number glued to the end); "2019-chinese-grand-prix-offence-…" loses its event prefix."""
    name = stem
    if "_" in stem:
        name = re.sub(r"[_\s]+", "-", fold(stem).lower())
        name = re.sub(r"-{2,}", "-", name).strip("-")
        name = re.sub(r"^doc-\d+-\d{4}-[a-z-]*?grand-prix-", "", name)
    # "2018_bahrain_grand_prix_2018_offence_…", also hyphenated ("2019-chinese-grand-prix-offence-car-10-…").
    wrapped = re.match(r"^\d{4}-[a-z-]*?grand-prix-(?:\d{4}-)?", name)
    if wrapped:
        name = name[wrapped.end() :]
        tail = re.search(r"-doc-\d+(?:-\d+)?$", name)
        number = doc_number(doc)
        if tail:
            name = name[: tail.start()]
        elif number:
            # Glued document number ("…incident-with-car-1128-0" is car 11 in document 28).
            name = re.sub(rf"(?<=[a-z0-9]){number}(?:-\d)?$", "", name)
    return name.strip("-")


def load(extracted: Path) -> list[dict]:
    docs = []
    for path in sorted(extracted.glob("[0-9][0-9][0-9][0-9]/*/*.json")):
        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(doc, dict):
            continue
        md_path = path.with_suffix(".md")
        doc["_md"] = md_path.read_text(encoding="utf-8") if md_path.exists() else ""
        doc["_path"] = path.relative_to(extracted).as_posix()
        doc["_year"] = int(path.parts[-3])
        doc["_event"] = path.parts[-2]
        doc["_stem"] = stem_of(path.stem, doc)
        docs.append(doc)
    return docs


def doc_number(doc: dict) -> int:
    match = re.search(r"\d+", str(doc.get("doc_number") or ""))
    return int(match.group()) if match else 0


# ---------------------------------------------------------------- events


def event_key(folder: str) -> str:
    """The folder name with accents folded ("são-paulo-grand-prix" -> "sao-paulo-grand-prix")."""
    return fold(folder).lower()


def gp_name(folder: str) -> str:
    key = event_key(folder)
    if key in GP_NAMES:
        return GP_NAMES[key]
    return re.sub(r"\s+grand\s+prix$", "", key.replace("-", " ")).title()


def is_round(folder: str, docs: list[dict]) -> bool:
    """A championship round: not a test, and its folder holds a session's classification or starting grid, or a
    stewards' decision (a cancelled event, like the 2020 Australian GP, has only its pre-event papers)."""
    if "test" in folder:
        return False
    return any(re.search(r"classification|starting-grid", doc["_stem"]) or is_decision(doc) for doc in docs)


def map_events(docs: list[dict]) -> tuple[dict[tuple[int, str], dict], dict]:
    """Event folder -> round and Grand Prix: each season's rounds in the order of the earliest document date (in
    that season) in each folder, with the rounds DDocs has no folder for (MISSING_EVENTS) in their slot."""
    by_event: dict[tuple[int, str], list[dict]] = defaultdict(list)
    for doc in docs:
        by_event[(doc["_year"], doc["_event"])].append(doc)
    starts: dict[int, list[tuple[str, str]]] = defaultdict(list)
    not_rounds = []
    for (year, folder), event_docs in sorted(by_event.items()):
        dates = sorted(
            str(d.get("date")) for d in event_docs if re.fullmatch(rf"{year}-\d\d-\d\d", str(d.get("date") or ""))
        )
        if not dates or not is_round(folder, event_docs):
            not_rounds.append(f"{year}/{folder}")
            continue
        starts[year].append((dates[0], folder))
    for year, missing in MISSING_EVENTS.items():
        if year in starts:
            starts[year].extend((day, folder) for folder, day in missing.items())
    events, calendar = {}, {}
    for year in sorted(starts):
        calendar[str(year)] = {}
        for index, (_, folder) in enumerate(sorted(starts[year]), start=1):
            name = gp_name(folder)
            missing = folder in MISSING_EVENTS.get(year, {})
            calendar[str(year)][str(index)] = name + (" (no DDocs folder)" if missing else "")
            if not missing:
                events[(year, folder)] = dict(r=str(index), gp=name)
    unmapped = sorted(f"{y}/{f}" for (y, f) in events if event_key(f) not in GP_NAMES)
    return events, dict(calendar=calendar, eventsNotRounds=not_rounds, unmappedEvents=unmapped)


# ---------------------------------------------------------------- decision blocks

DECISION_STEM = re.compile(
    r"^(?:doc-\d+-|corrected-|correction-|replacement-for-document-\d+-)*(?:(?:race|sprint|qualifying)-)?"
    r"(?:decisions?|infringe?ments?|offences?)\b|^correction-replaces-document-\d+-"
)
# Names that say nothing about the document (2018 Australian GP: "acfrog…" export names): a decision only when its
# text has the stewards' "determine the following" and a Decision field.
OPAQUE_STEM = re.compile(r"^acfrog")
# Not a decision about a car / driver / team, or not one the curated file keeps.
EXCLUDED_STEM = re.compile(
    r"deleted-lap|protest|right-of-review|review-of-decision|schedule|stewards-panel|notice-of-intention|"
    r"appeal|lodgement|driver-change|withdrawal|permission|waver|waiver|drying-grid|"
    r"clarification|failing-to-set|failure-to-set|-107|replacement-components|cover-on-period|team-principal|"
    r"request-for"
)
# A corrected, updated, replacement or numbered copy of another document.
COPY_STEM = re.compile(
    r"^(?:doc-\d+-)?(?:corrected|correction|replacement)-|-(?:v\d+|updated|corrected|correction)\.json$"
)
# Multi-car lists of SC2-SC1 times are notes, not decisions (a car's own SC2-SC1 decision is kept).
SC_LIST = re.compile(r"sc2-sc1|sc1-sc2")


def is_decision(doc: dict) -> bool:
    stem = doc["_stem"]
    if OPAQUE_STEM.search(stem):
        text = flat(doc["_md"])
        return bool(re.search(r"determine the following", text) and re.search(r"\bDecision\b", text))
    if not DECISION_STEM.search(stem) or EXCLUDED_STEM.search(stem):
        return False
    if (SC_LIST.search(stem) or "starting-procedure" in stem) and not re.search(r"car-\d", stem):
        return False
    # The last form: a 2018 decision extracted as one table of label rows ("| Fact | Car 9 passed | …").
    return bool(
        re.search(r"No\s*/\s*Driver|Competitor|\|\s*Car\s*\|\s*Driver", flat(doc["_md"]))
        or re.search(r"(?m)^\|\s*Fact\s*\|.*\n(?:.*\n)*?\|\s*Decision\s*\|", doc["_md"])
    )


LABELS = (
    "Competitor",
    "Time",
    "Session",
    "Fact",
    "Offence|Infringement|Infringment|Alleged Infringement|Alleged Offence",
    "Decision",
    "Reason",
)


def block_fields(text: str) -> dict[str, str]:
    """The labelled fields of the decision block, in document order."""
    start = re.search(r"No\s*/\s*Driver|No\s*/\s*Competitor|\bCompetitor\b|\bSession\b", text)
    if not start:
        return {}
    body = text[start.start() :]
    fields = {}
    cursor = 0
    head_end = None
    for label in LABELS:
        match = re.compile(r"\b(?:" + label + r")\b").search(body, cursor)
        if not match:
            continue
        if head_end is None:
            head_end = match.start()
        fields[label.split("|")[0]] = match
        cursor = match.end()
    ordered = sorted(fields.items(), key=lambda kv: kv[1].start())
    out = {"_head": body[: head_end or 0]}
    for i, (name, match) in enumerate(ordered):
        end = ordered[i + 1][1].start() if i + 1 < len(ordered) else len(body)
        out[name] = body[match.end() : end].strip(" :.-")
    return out


def stewards_of(md: str) -> list[str]:
    """Names from the closing signature headings ("### Garry Connelly Mathieu Remmerie"): a name's words are
    joined by no-break spaces, names by plain spaces."""
    lines = [ln.strip() for ln in md.strip().splitlines() if ln.strip()]
    tail = []
    for line in reversed(lines):
        if line.startswith("#"):
            tail.append(line.lstrip("#").strip())
        else:
            break
    tail.reverse()
    names = []
    for line in tail:
        line = re.sub(r"^.*?(?:time\s+limits|limits)\.", "", line, flags=re.I)
        line = line.replace("The\xa0Stewards", " ").replace("The Stewards", " ")
        for token in line.split(" "):
            name = fold(token.replace("\xa0", " ").strip(" .,"))
            words = name.split()
            if len(words) >= 2 and all(w[:1].isupper() or w in ("de", "van", "von", "al") for w in words):
                names.append(name)
    return names


def team_of(text: str) -> str:
    low = fold(text).lower()
    for key, team in TEAMS:
        if key in low:
            return team
    return ""


def canon_driver(name: str) -> str:
    name = fold(name)
    name = re.sub(r"\s*\(.*$", "", name)
    name = re.sub(r"\s+(?:Competitor|Time|Session|Fact|Reason|Decision|Offence|Infringement)\b.*$", "", name).strip(
        " .,"
    )
    return DRIVER_ALIASES.get(name.lower(), name)


def session_of(text: str, plain_race: bool = True) -> str:
    low = fold(text).lower()
    for pattern, code in SESSIONS:
        if not plain_race and pattern.startswith(r"\brace"):
            continue
        if re.search(pattern, low):
            return code
    return ""


def allegation_of(title: str, fact: str, offence: str) -> str:
    low_fact = fold(fact + " " + offence).lower()
    # Rule 3: a practice start in the wrong place is a "Practice Start Infringement", also when the decision cites
    # the Race Director's event notes or the pit lane rules.
    if re.search(r"practice start", low_fact + " " + fold(title).lower()):
        return "Practice Start Infringement"
    for pattern, category in FACT_ALLEGATIONS:
        if re.search(pattern, low_fact):
            return category
    low_title = fold(title).lower().strip()
    weak = weak_title(low_title)
    sources = (low_fact, low_title) if weak else (low_title, low_fact)
    for low in sources:
        for pattern, category in ALLEGATIONS:
            if re.search(pattern, low):
                return category
    if weak:
        return "Causing a Collision"
    # Weighing (2018-2019: "failure to stop for weighing", "FIA scales") is technical unless a rule above matched
    # (2025 Spain: weighed late against the Race Director's event notes).
    if re.search(r"weigh|\bscales\b", low_title + " " + low_fact):
        return "Technical Infringement"
    return ""


FINE = re.compile(r"(?:€|eur(?:os?)?\b|\$|usd\b)\s*(\d[\d,.\s]*\d|\d)", re.I)
FINE_AFTER = re.compile(r"(\d[\d,.]*\d)\s*(?:€|eur(?:os?)?\b)", re.I)


def money(text: str) -> float:
    total = 0.0
    for match in list(FINE.finditer(text)) + list(FINE_AFTER.finditer(text)):
        value = re.sub(r"[,.\s]", "", match.group(1))
        if value.isdigit():
            total = max(total, float(value))
    return total


GRID = (
    re.compile(
        r"(?:drop|demot\w+|relegat\w+)\s+(?:of\s+|by\s+)?(?:a\s+)?(?:further\s+)?"
        + NUM
        + r"\s+(?:\(\d+\)\s+)?(?:grid\s+)?(?:positions?|places?)"
    ),
    re.compile(NUM + r"\s*(?:-\s*)?(?:grid\s+)?(?:place|position)s?\s+(?:grid\s+)?(?:drop|penalty)"),
    re.compile(r"grid (?:place |position )?(?:penalty|drop) of\s+" + NUM),
)
TIME = (
    re.compile(NUM + r"\s*(?:\(\d+\)\s*)?(?:-\s*)?seconds?\s+(?:time\s+)?penalty"),
    re.compile(r"time penalty of\s+" + NUM + r"\s*(?:-\s*)?seconds?"),
    re.compile(r"converted (?:in)?to an? " + NUM + r"\s*(?:-\s*)?seconds?"),
)


def outcome_of(decision: str) -> dict:
    low = fold(decision).lower()
    out: dict = dict(o=[], f=0.0, p=0.0, tp=0.0, gpn=0.0, gpr="")
    o = out["o"]
    if re.search(r"no further action|\bnfa\b|no penalty(?! point)|no action", low):
        o.append("No Further Action")
    if re.search(r"disqualif", low):
        o.append("DSQ")
    if re.search(r"drive[- ]through", low):
        o.append("Drive Through Penalty")
    if re.search(r"stop[\s-]*(?:and|&)?[\s-]*go\b", low):
        o.append("10 Second Stop and Go")
    for pattern in TIME:
        tp = pattern.search(low)
        if tp:
            if "Drive Through Penalty" not in o and "10 Second Stop and Go" not in o:
                o.append("Time Penalty")
            out["tp"] = float(number(tp.group(1)))
            break
    grid = next((m for m in (p.search(low) for p in GRID) if m), None)
    if grid:
        o.append("Grid Penalty")
        out["gpn"] = float(number(grid.group(1)))
        out["gpr"] = str(number(grid.group(1)))
    elif re.search(r"(?:back|rear) of the (?:starting )?grid|behind (?:any|all) other", low):
        o.append("Grid Penalty")
        out["gpn"], out["gpr"] = 19.0, "19"
    elif re.search(r"from (?:the )?pit ?lane|pit ?lane start", low):
        o.append("Grid Penalty")
        out["gpr"] = "Pit Lane"
    if re.search(r"reprimand", low):
        o.append("Reprimand")
    elif re.search(r"warning", low):
        o.append("Warning")
    if re.search(r"penalty laps?\b", low):
        o.append("Penalty Lap")
    if re.search(
        r"lap times?\b[^.]{0,80}?\b(?:is|are) deleted|lap time\w* (?:\w+ )?deleted|"
        r"deletion of (?:the )?(?:relevant |\d+ )?lap",
        low,
    ):
        o.append("Lap Time Deleted")
    if re.search(
        r"suspended from|suspension of the super ?licen|super ?licen\w* (?:is |of the driver of car \d+ is )?suspended",
        low,
    ):
        o.append("License Suspension")
    if re.search(r"work of public interest|community service|public service", low):
        o.append("Community Service")
    fine = money(decision)
    if fine > 0 or re.search(r"\bfined?\b", low):
        o.append("Fine")
        out["f"] = fine
    pts = re.search(NUM + r"\s+penalty\s+points?", low)
    if pts and not re.search(r"no\s+penalty\s+points?", low):
        value = number(pts.group(1))
        if 0 < value <= 6:
            o.append("Penalty Points")
            out["p"] = float(value)
    seen = []
    for name in OUTCOME_ORDER:
        if name in o and name not in seen:
            seen.append(name)
    out["o"] = ", ".join(seen)
    return out


def notes_of(result: dict, session_text: str, reason: str, decision: str) -> str:
    """The few notes the curated file writes the same way each time."""
    low = fold(reason + " " + decision).lower()
    if "No Further Action" in result["o"] and re.search(r"racing incident", low):
        return "Racing Incident"
    if re.search(r"reconnaissance|recon\b", fold(session_text).lower()):
        return "Recon. Laps"
    if result["o"] == "DSQ" and re.search(r"qualifying classification", low):
        return "DSQ from Qualifying Classification"
    return ""


# ---------------------------------------------------------------- build


def season_maps(docs: list[dict]) -> tuple[dict, dict]:
    drivers: dict[tuple[int, int], Counter] = defaultdict(Counter)
    teams: dict[tuple[int, int], Counter] = defaultdict(Counter)
    for doc in docs:
        text = flat(doc["_md"])
        for match in re.finditer(r"Driver\s+(\d{1,2})\s*[-–]\s*([A-Z][\w'\-]+(?: [A-Z][\w'\-]+){1,2})", text):
            drivers[(doc["_year"], int(match.group(1)))][canon_driver(match.group(2))] += 1
        for match in re.finditer(r"driver of car\s+(\d{1,2})\s*\(([^)]+)\)", text, re.I):
            drivers[(doc["_year"], int(match.group(1)))][canon_driver(match.group(2))] += 1
        car = doc.get("car_number")
        if isinstance(car, int) and doc.get("driver"):
            drivers[(doc["_year"], car)][canon_driver(doc["driver"])] += 1
            team = team_of(str(doc.get("team") or ""))
            if team:
                teams[(doc["_year"], car)][team] += 1
    return (
        {k: v.most_common(1)[0][0] for k, v in drivers.items()},
        {k: v.most_common(1)[0][0] for k, v in teams.items()},
    )


HEAD_DRIVER = re.compile(r"(\d{1,2})\s*[-–]\s*([A-Z][^\d,]*?)(?=\s*,|\s+and\b|\s+\d{1,2}\s*[-–]|\s*$)")


def table_entrants(md: str) -> list[tuple[int, str, str, str]]:
    """(car, driver, competitor, own penalty) from a decision's table of cars, if it has one."""
    rows: list[tuple[int, str, str, str]] = []
    lines = [ln.strip() for ln in md.replace("\xa0", " ").splitlines()]
    header: list[str] | None = None
    for line in lines:
        if not line.startswith("|"):
            header = None
            continue
        cells = [c.strip() for c in line.strip("|").split("|")]
        if header is None:
            header = [c.lower() for c in cells]
            if not any("driver" in c for c in header):
                header = []
            continue
        if not header or set("".join(cells)) <= set("-: "):
            continue
        cell = dict(zip(header, cells, strict=False))
        car_text = next((v for k, v in cell.items() if k in ("car", "car no", "no.", "car number")), "")
        driver_text = next((v for k, v in cell.items() if "driver" in k), "")
        match = re.match(r"(\d{1,2})\s*[-–]\s*(.+)$", driver_text)
        if match:
            car_text, driver_text = match.group(1), match.group(2)
        if not car_text.strip().isdigit():
            continue
        competitor = next((v for k, v in cell.items() if "competitor" in k or k == "team"), "")
        penalty = next((v for k, v in cell.items() if "penalty" in k or "decision" in k), "")
        rows.append((int(car_text), driver_text, competitor, penalty))
    return rows


def entrants(doc: dict, head: str) -> list[tuple[int | None, str, str, str]]:
    """(car, driver as written, competitor, own penalty) for every car the decision is about."""
    rows = table_entrants(doc["_md"])
    if rows:
        return rows
    names = [(int(m.group(1)), m.group(2), "", "") for m in HEAD_DRIVER.finditer(re.sub(r"^.*?Driver", "", head))]
    if names:
        return names
    match = re.search(r"\bcar-(\d{1,2})\b", doc["_stem"])
    if match:
        return [(int(match.group(1)), "", "", "")]
    # A decision about a team ("Infringement - Williams equipment in pit lane") stays a team row: the extractor's
    # car_number there is a guess from the text.
    return [(None, "", "", "")]


# Categories about another car: their "incident involving" may come from the reasons too.
TWO_CAR = {
    "Causing a Collision",
    "Forcing Another Car Off Track",
    "Impeding",
    "Leaving the Track and Gaining an Advantage",
    "Driving Erratically",
    "Leaving the Track and Rejoining Unsafely",
    "Unsafe Release",
    "Blue Flag Infringement",
    "Dangerous Driving",
    "Pit Lane Incident",
    "Pit Lane Infringement",
}

# A steward's name the extraction misreads the same way in every document of an event, so the spelling repair
# (a rare name close to a frequent one) can't catch it.
STEWARD_ALIASES = {"Christopher Mcttiahon": "Christopher McMahon"}


def team_in(text: str) -> str:
    """The team named first in an entry list's team and constructor columns ("BWT Alpine F1 Team Alpine
    Mercedes" is Alpine); of two names at the same place the longer wins ("Aston Martin Red Bull Racing")."""
    low = fold(text).lower()
    found = [(low.find(key), -len(key), team) for key, team in TEAMS if key in low]
    return min(found)[2] if found else ""


ENTRY = re.compile(r"(?<!\S)(\d{1,2})\s+(?:[A-Z]{3}\s+)?[A-Z][\w'.-]*(?:\s+[A-Z][\w'.-]*){1,3}\s+[A-Z]{3}\s")


def entry_teams(docs: list[dict]) -> dict[tuple[int, str, int], set[tuple[str, str]]]:
    """(season, event folder, car) -> (entry text, team) for each line the event's entry lists (first, revised or
    corrected) give the car."""
    teams: dict[tuple[int, str, int], set[tuple[str, str]]] = defaultdict(set)
    for doc in docs:
        if "entry-list" not in doc["_stem"]:
            continue
        text = fold(flat(doc["_md"]))
        header = re.search(r"\bConstructor\b", text)
        if not header:
            continue
        text = text[header.end() :]
        starts = list(ENTRY.finditer(text))
        for i, match in enumerate(starts):
            end = starts[i + 1].start() if i + 1 < len(starts) else len(text)
            team = team_in(text[match.end() : end])
            if team:
                teams[(doc["_year"], doc["_event"], int(match.group(1)))].add((text[match.start() : end].lower(), team))
    return teams


def check_teams(rows: list[dict], entries: dict[tuple[int, str, int], set[tuple[str, str]]]) -> dict:
    """Rule 5: a row's team is the competitor its decision names. When the event's entry list gives the car a
    different team (a decision that names the wrong competitor), the row takes the driver's team from the
    season's other decisions, if the entry list agrees with it, else the entry list's team. A driver's
    season-long team alone never overrides the competitor line: drivers change seats in a season (2025: Lawson
    and Tsunoda after round 2; 2026: Lawson at Oracle Red Bull Racing in Zandvoort, Monza and Madrid, as the
    entry lists show). An entry list line counts only when it names the row's driver, so a misread line can't
    move a row."""
    season: dict[tuple[int, str], Counter] = defaultdict(Counter)
    for row in rows:
        if row["d"] and row["t"]:
            season[(row["y"], row["d"])][row["t"]] += 1
    changed, unchecked, differs_from_season = [], 0, []
    for row in rows:
        if row["_car"] is None or not row["t"]:
            continue
        majority = season[(row["y"], row["d"])].most_common(1)[0][0] if row["d"] else row["t"]
        if majority != row["t"]:
            differs_from_season.append(f"{row['_source']}: {row['d']} {row['t']} (season: {majority})")
        surname = row["d"].split()[-1].lower() if row["d"] else ""
        listed = {
            team
            for line, team in entries.get((row["y"], row["_event"], row["_car"]), ())
            if surname and surname in line
        }
        if not listed:
            unchecked += 1
            continue
        if row["t"] in listed:
            continue
        team = majority if majority in listed else sorted(listed)[0]
        changed.append(f"{row['_source']}: {row['d']} {row['t']} -> {team}")
        row["t"] = team
    return dict(
        changedByEntryList=changed,
        rowsWithoutEntryList=unchecked,
        differFromDriversSeasonTeam=differs_from_season,
    )


def build(docs: list[dict]) -> tuple[list[dict], dict]:
    events, event_info = map_events(docs)
    car_driver, car_team = season_maps(docs)

    # Every event's stewards panel: the names most often signed under its decisions.
    # A name signed fewer than three times is an extraction slip ("Christopher Mcttiahon") when it is close
    # to a name signed often.
    signed = {
        id(doc): stewards_of(doc["_md"])
        for doc in docs
        if str(doc.get("from") or "").lower().startswith("the stewards") or "stewards" in doc["_stem"]
    }
    counts = Counter(name for names in signed.values() for name in names)
    common = [name for name, n in counts.items() if n >= 3]

    def steward(name: str) -> str:
        if name in STEWARD_ALIASES:
            return STEWARD_ALIASES[name]
        if counts[name] >= 3:
            return name
        close = difflib.get_close_matches(name, common, n=1, cutoff=0.8)
        return close[0] if close else name

    panels: dict[tuple[int, str], Counter] = defaultdict(Counter)
    for doc in docs:
        names = [steward(n) for n in signed.get(id(doc), [])]
        if 3 <= len(names) <= 5:
            panels[(doc["_year"], doc["_event"])][tuple(names)] += 1

    candidates: list[dict] = []
    skipped: dict[str, list[str]] = defaultdict(list)
    for doc in docs:
        key = (doc["_year"], doc["_event"])
        if key not in events or not is_decision(doc):
            continue
        text = flat(doc["_md"])
        fields = block_fields(flat(re.sub(r"(?m)^\s*\|.*$", " ", doc["_md"])))
        if "Decision" not in fields:
            # A decision extracted as a table of label rows: its fields are the table's text.
            fields = block_fields(text)
        head = fields.get("_head", "")
        title = re.sub(
            r"^(?:doc-\d+-|corrected-|correction-replaces-document-\d+-|correction-|replacement-for-document-\d+-)*",
            "",
            "" if OPAQUE_STEM.search(doc["_stem"]) else doc["_stem"],
        )
        title = re.sub(r"^(?:(?:race|sprint|qualifying)-)?(?:decisions?|infringe?ments?|offences?)-", "", title)
        title = re.sub(r"^car-\d+-?", "", title).replace("-", " ")
        fact = fields.get("Fact", "")
        offence = fields.get("Offence", "")
        decision = fields.get("Decision", "")
        result = outcome_of(decision)
        for fallback in (str(doc.get("penalty") or ""), str(doc.get("decision") or ""), offence):
            if result["o"]:
                break
            result = outcome_of(fallback)
        if result["o"] == "Lap Time Deleted":
            skipped["lap time deletion only"].append(doc["_path"])
            continue
        session_text = fields.get("Session", "")
        if not session_text:
            match = re.search(r"\bSession\s+(.{3,40}?)\s+(?:Fact|Time|Offence|Infringement)\b", text)
            session_text = match.group(1) if match else ""
        session = session_of(session_text)
        if not session and len(str(doc.get("session") or "")) < 40:
            session = session_of(str(doc.get("session") or ""))
        if not session:
            session = session_of(title, plain_race=False)
        if not session and re.search(PRE_RACE_TOPICS, fold(title + " " + fact).lower()):
            session = "Pre-Race"
        allegation = allegation_of(title, fact, offence)
        if not allegation and not result["o"]:
            skipped["no allegation and no outcome"].append(doc["_path"])
            continue
        cars = entrants(doc, head)
        own = {c for c, _, _, _ in cars if c is not None}
        reason = fields.get("Reason", "")
        others: list[int] = []
        if len(cars) == 1:
            for match in re.finditer(r"\bcars?\s+((?:\d{1,2}(?:\s*(?:,|and|&)\s*)?)+)", fact + " " + title, re.I):
                for num in re.findall(r"\d{1,2}", match.group(1)):
                    if int(num) not in own and int(num) not in others:
                        others.append(int(num))
            if not others and allegation in TWO_CAR:
                for match in re.finditer(r"\bcars?\s+((?:\d{1,2}(?:\s*(?:,|and|&)\s*)?)+)", reason, re.I):
                    for num in re.findall(r"\d{1,2}", match.group(1)):
                        if int(num) not in own and int(num) not in others:
                            others.append(int(num))
        inv = ", ".join(n for n in (car_driver.get((doc["_year"], c), "") for c in others) if n)
        panel = panels.get(key)
        stewards = list(panel.most_common(1)[0][0]) if panel else [steward(n) for n in stewards_of(doc["_md"])]
        ev = events[key]
        for index, (car, written, competitor, own_penalty) in enumerate(cars):
            row_result = outcome_of(own_penalty) if own_penalty and outcome_of(own_penalty)["o"] else result
            driver = car_driver.get((doc["_year"], car), "") if car is not None else ""
            driver = driver or (canon_driver(written) if written else "")
            team = (
                team_of(competitor)
                or team_of(fields.get("Competitor", ""))
                or team_of(head)
                or (car_team.get((doc["_year"], car), "") if car is not None else "")
                or team_of(str(doc.get("to") or ""))
            )
            if not driver and not team:
                skipped["no driver or team"].append(doc["_path"])
                continue
            candidates.append(
                dict(
                    _source=doc["_path"],
                    _stem=doc["_stem"],
                    _hash=doc.get("source_hash"),
                    _doc=doc_number(doc),
                    _date=str(doc.get("date") or ""),
                    _event=doc["_event"],
                    _car=car,
                    _idx=index,
                    _title=title,
                    _body=fold(f"{session_text} {fact} {offence} {decision} {reason}").lower(),
                    _text=text,
                    y=doc["_year"],
                    r=ev["r"],
                    gp=ev["gp"],
                    d=driver,
                    t=team,
                    s=session,
                    a=allegation,
                    o=row_result["o"],
                    f=row_result["f"],
                    p=row_result["p"],
                    inv=inv if inv != driver else "",
                    st=stewards[:5],
                    tp=row_result["tp"],
                    gpn=row_result["gpn"],
                    gpr=row_result["gpr"],
                    n=notes_of(row_result, session_text, reason, decision),
                )
            )

    # Corrected / replacement / post-review copies replace the documents they name; same PDF once.
    superseded = set()
    for row in candidates:
        for match in re.finditer(
            r"(?:replac\w*|supersed\w*|correct\w*|review\w*|revok\w*|revers\w*|amend\w*)\s+"
            r"(?:of\s+|for\s+)?(?:the\s+)?(?:decision|document)s?\s+(?:no\.?\s*)?(\d+)",
            row["_text"],
            re.I,
        ):
            ref = int(match.group(1))
            if ref != row["_doc"]:
                superseded.add((row["y"], row["_event"], ref))
        match = re.match(r"(?:replacement-for|correction-replaces)-document-(\d+)", row["_stem"])
        if match:
            superseded.add((row["y"], row["_event"], int(match.group(1))))
    rows: list[dict] = []
    seen: dict[tuple, tuple] = {}
    ordered = sorted(candidates, key=lambda c: (c["y"], c["_event"], -c["_doc"], c["_source"]))
    for row in ordered:
        if (row["y"], row["_event"], row["_doc"]) in superseded:
            skipped["superseded"].append(row["_source"])
            continue
        title = re.sub(r"\b(?:v\d+|\d|updated|corrected|correction)$", "", row["_title"]).strip()
        # "offence-car-99-correction-impeding-car-18" (2019) corrects "offence-car-99-impeding-car-18".
        title = re.sub(r"\s+", " ", re.sub(r"\b(?:corrected|correction)\b", " ", title)).strip()
        copy = bool(COPY_STEM.search(row["_stem"] + ".json") or re.search(r"-correct(?:ed|ion)-", row["_stem"]))
        same = seen.get(("same", row["y"], row["_event"], row["_car"], row["d"], row["t"], title))
        pdf = seen.get(("pdf", row["_hash"], row["d"], row["t"])) if row["_hash"] else None
        # A repeat inside one document (a table listing a car twice) is a separate decision. The same title in two
        # documents is one decision when one is a corrected / updated / replacement copy, both carry the same
        # document number or the same text (fact to reasons); otherwise "…-1", "…-2" are a driver's separate
        # offences (fourth and fifth track-limits breaches). A corrected copy replaces only a decision of the same
        # session (2018 Russia: the corrected P3 power unit decision leaves the P1 one).
        if (pdf and pdf[0] != row["_source"]) or (
            same
            and same[0] != row["_source"]
            and (((copy or same[2]) and same[4] == row["s"]) or same[1] == row["_doc"] or same[3] == row["_body"])
        ):
            skipped["corrected or duplicate copy"].append(row["_source"])
            continue
        value = (row["_source"], row["_doc"], copy, row["_body"], row["s"])
        seen[("same", row["y"], row["_event"], row["_car"], row["d"], row["t"], title)] = value
        if row["_hash"]:
            seen[("pdf", row["_hash"], row["d"], row["t"])] = value
        rows.append(row)

    # Penalties a right-of-review decision removed stay in the file (as the curated rows do) with a note.
    overturned = set()
    for doc in docs:
        text = flat(doc["_md"])
        if not re.search(r"right[- ]of[- ]review", doc["_stem"] + " " + text, re.I):
            continue
        if not re.search(r"rescind|revers|removed|overturn", text, re.I):
            continue
        for match in re.finditer(
            r"penalt(?:y|ies)\s+(?:applied\s+|imposed\s+)?(?:to|on)\s+car\s+(\d+)\s+in\s+document(?:\s+number)?\s+(\d+)",
            text,
            re.I,
        ):
            overturned.add((doc["_year"], doc["_event"], int(match.group(2))))
    overturned_rows: list[str] = []
    for row in rows:
        if (row["y"], row["_event"], row["_doc"]) in overturned:
            row["n"] = "Penalty overturned by Right of Review"
            overturned_rows.append(row["_source"])

    # Rule 2: a pit lane decision that names another car is a "Pit Lane Incident", any other a "Pit Lane
    # Infringement".
    for row in rows:
        if row["a"] in ("Pit Lane Incident", "Pit Lane Infringement"):
            row["a"] = "Pit Lane Incident" if row["inv"] else "Pit Lane Infringement"

    team_check = check_teams(rows, entry_teams(docs))
    rows.sort(key=lambda c: (c["y"], int(c["r"]), c["_doc"], c["_source"], c["_idx"]))
    info = dict(
        candidates=len(candidates),
        rows=len(rows),
        excluded={reason: sorted(set(paths)) for reason, paths in sorted(skipped.items())},
        overturnedKeptWithNote=sorted(set(overturned_rows)),
        teamCheck=team_check,
        **event_info,
    )
    return rows, info


KEYS = ("y", "r", "gp", "d", "t", "s", "a", "o", "f", "p", "inv", "st")


def public(row: dict) -> dict:
    out = {k: row[k] for k in KEYS}
    st = list(row["st"])[:5]
    for i in range(5):
        out[f"st{i + 1}"] = st[i] if i < len(st) else ""
    out.update(tp=row["tp"], gpn=row["gpn"], gpr=row["gpr"], n=row["n"])
    return out


def file_of(rows: list[dict], colors: dict[str, str]) -> dict:
    data = [public(r) for r in rows]
    lookups = dict(
        years=sorted({r["y"] for r in data}, reverse=True),
        drivers=sorted({r["d"] for r in data}),
        teams=sorted({r["t"] for r in data}),
        sessions=sorted({r["s"] for r in data}),
        outcomes=sorted({r["o"] for r in data}),
        stewards=sorted({s for r in data for s in r["st"]}),
    )
    return dict(metadata=dict(total_records=len(data), team_colors=colors, lookups=lookups), data=data)


def blank_fields(row: dict) -> list[str]:
    """Fields a row should have but doesn't (a team row has no driver by design)."""
    blank = [k for k in ("r", "gp", "t", "s", "a", "o") if not row[k]]
    if not row["d"] and row["_car"] is not None:
        blank.append("d")
    if not row["st"]:
        blank.append("st")
    return blank


def validation_of(rows: list[dict], info: dict, colors: dict[str, str], bad_colors: list[str]) -> dict:
    per_round: Counter = Counter((r["y"], r["r"]) for r in rows)
    calendar = {
        year: {rnd: dict(gp=gp, rows=per_round[(int(year), rnd)]) for rnd, gp in rounds.items()}
        for year, rounds in info["calendar"].items()
    }
    return dict(
        totalRecords=len(rows),
        rowsPerYear={str(y): n for y, n in sorted(Counter(r["y"] for r in rows).items())},
        calendar=calendar,
        allegations=dict(sorted(Counter(r["a"] for r in rows).items())),
        outcomes=dict(sorted(Counter(r["o"] for r in rows).items())),
        decisionDocuments=info["candidates"],
        excluded=info["excluded"],
        excludedCounts={reason: len(paths) for reason, paths in info["excluded"].items()},
        overturnedKeptWithNote=info["overturnedKeptWithNote"],
        rowsWithBlankFields=[f"{r['_source']}: {', '.join(blank_fields(r))}" for r in rows if blank_fields(r)],
        notParsed=dict(
            unmappedEvents=info["unmappedEvents"],
            teamsWithoutColour=sorted({r["t"] for r in rows if r["t"] and r["t"] not in colors}),
            invalidColours=bad_colors,
        ),
        eventsNotRounds=info["eventsNotRounds"],
        teamCheck=info["teamCheck"],
    )


def write_if_changed(path: Path, text: str) -> bool:
    if path.exists() and path.read_text(encoding="utf-8") == text:
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--extracted-dir", type=Path, default=Path("extracted"))
    parser.add_argument("--out-dir", type=Path, default=Path("penalties"))
    parser.add_argument("--first-year", type=int, default=FIRST_YEAR)
    args = parser.parse_args()

    docs = [d for d in load(args.extracted_dir) if d["_year"] >= args.first_year]
    if not docs:
        print(f"no extracted documents under {args.extracted_dir}; nothing written", file=sys.stderr)
        return 1
    colors_path = args.out_dir / "team_colors.json"
    try:
        colors = json.loads(colors_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        print(f"cannot read {colors_path}: {error}; nothing written", file=sys.stderr)
        return 1
    bad_colors = sorted(k for k, v in colors.items() if not re.fullmatch(r"#[0-9A-Fa-f]{6}", str(v)))
    rows, info = build(docs)
    out = file_of(rows, colors)
    report = validation_of(rows, info, colors, bad_colors)
    wrote = write_if_changed(
        args.out_dir / "f1_penalties.json", json.dumps(out, ensure_ascii=False, separators=(",", ":")) + "\n"
    )
    write_if_changed(args.out_dir / "validation.json", json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(
        f"penalties: {len(rows)} decisions ({'updated' if wrote else 'unchanged'}); "
        f"per year {report['rowsPerYear']}; rows with a blank field {len(report['rowsWithBlankFields'])}; "
        f"not parsed {report['notParsed']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
