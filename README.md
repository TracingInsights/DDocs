# FIA F1 Document Scraper

You can browse these FIA F1 Decision Documents at https://tracinginsights.com/ or f1tel.com. Also able to download these as pdf/images on website.


Automatically scrapes Formula 1 decision documents (PDFs) from the [FIA website](https://www.fia.com/documents/championships/fia-formula-one-world-championship-14) and stores them in this repository.

## Directory Structure

```
documents/
├── 2026/
│   ├── chinese-grand-prix/
│   │   ├── championship-points.pdf
│   │   ├── final-starting-grid.pdf
│   │   └── ...
│   ├── australian-grand-prix/
│   │   └── ...
│   └── ...
├── 2025/
│   └── ...
└── manifest.json
```

## How It Works

- A GitHub Action runs every **3 hours** to check for new documents and transcripts
- Uses `asyncio` + `aiohttp` for parallel AJAX discovery and PDF downloads (15 concurrent downloads)
- All events within a season are discovered in parallel via AJAX
- Press conference transcripts are automatically scraped and converted to Markdown
- A `manifest.json` tracks all downloaded URLs to avoid duplicates
- **Automatic releases** are created whenever documents are updated, enabling access via jsDelivr CDN

## Accessing Data via CDN

You can access the latest documents and data using jsDelivr CDN with the `/latest` tag:

```bash
# Latest manifest (list of all documents)
https://cdn.jsdelivr.net/gh/TracingInsights/DDocs@latest/documents/manifest.json

# Latest season classifications
https://cdn.jsdelivr.net/gh/TracingInsights/DDocs@latest/classification/2025/classifications.json

# Specific event classifications
https://cdn.jsdelivr.net/gh/TracingInsights/DDocs@latest/classification/2025/australian-grand-prix/classifications.json

# Specific document (example)
https://cdn.jsdelivr.net/gh/TracingInsights/DDocs@latest/documents/2026/australian-grand-prix/final-starting-grid.pdf

# Transcript (example)
https://cdn.jsdelivr.net/gh/TracingInsights/DDocs@latest/documents/2026/australian-grand-prix/press-conference-drivers.md
```

The `@latest` tag always points to the most recent release, automatically updated every time new documents are scraped.

## Extracted PDF Text

PDFs can be extracted into RAG-ready Markdown plus structured JSON metadata:

```bash
# Extract all PDFs that are missing from extracted/manifest.json
uv run python extract.py

# Extract only one season or event
uv run python extract.py --year 2024
uv run python extract.py --year 2024 --event austrian-grand-prix

# Preview or limit work
uv run python extract.py --dry-run
uv run python extract.py --limit 100
```

Outputs are written under `extracted/{year}/{event}/`:

- `{pdf-stem}.md` contains Markdown text and tables from Kreuzberg.
- `{pdf-stem}.json` contains source hash, FIA header fields, document type, and P0 decision/summons fields where present.
- `images/` contains non-header images. FIA banner/logo images are skipped with a position and width heuristic.
- `extracted/manifest.json` tracks source hashes, success/failure state, page counts, image counts, and table counts for incremental reruns.

## Penalty Points

`penalty_points.py` runs after every extraction and writes `penalty-points/penalty_points.json`: every driver who
holds Super Licence penalty points that have not expired, with each incident's points, expiry date (12 months after
the incident), Grand Prix and reason. It reads the extracted stewards' decisions of the current and previous season,
takes points written as words from the decision text when the extractor missed them, drops points that a right of
review removed, and counts a re-issued or corrected decision once. `penalty-points/validation.json` checks every
decision that states the driver's 12-month total against the running total computed from the decisions.

```bash
https://cdn.jsdelivr.net/gh/TracingInsights/DDocs@latest/penalty-points/penalty_points.json

uv run python penalty_points.py --today 2026-12-09   # as of a given day
```

## Penalties Dashboard

`penalties_dashboard.py` runs after every extraction and writes `penalties/f1_penalties.json`: every stewards'
decision about a car, a driver or a team from 2020 on (season, round, Grand Prix, driver, team, session,
allegation, outcome, fine, penalty points, time and grid penalties, other cars involved, stewards), in the shape the
TracingInsights F1 penalties dashboard reads. It parses the extracted decisions' Markdown, numbers each season's
rounds in calendar order and takes team colours from the committed `penalties/team_colors.json`. The script's
docstring lists which documents count and the rules for the cases the documents leave open.
`penalties/validation.json` lists the rows per season and round, the documents left out and why, rows with a blank
field and anything the script could not parse.

```bash
https://cdn.jsdelivr.net/gh/TracingInsights/DDocs@latest/penalties/f1_penalties.json

uv run python penalties_dashboard.py   # reads extracted/2020 on, writes penalties/
```

## Manual Usage

```bash
# Install dependencies
uv sync

# Scrape all available seasons
uv run python scraper.py

# Scrape a specific year
uv run python scraper.py --year 2025

# Scrape press conference transcripts for 2026 (standard mode)
uv run python transcript_scraper.py --year 2026

# Scrape transcripts with aggressive discovery (checks hub pages)
uv run python transcript_scraper.py --year 2026 --aggressive

# Scrape transcripts with super-aggressive discovery (checks hub + timing pages + PDFs)
uv run python transcript_scraper.py --year 2026 --super-aggressive

# Scrape all historical transcripts (2018-2022)
uv run python transcript_scraper.py --all-historical --super-aggressive

# Scrape 2025 HTML classification tables into classification/ JSON
uv run python fetch_event_classifications.py

# Scrape the dedicated 2018 classification parser/profile
uv run python fetch_event_classifications.py --year 2018

# Scrape the dedicated 2019 classification parser/profile
uv run python fetch_event_classifications.py --year 2019

# Scrape the dedicated 2020 classification parser/profile
uv run python fetch_event_classifications.py --year 2020

# Scrape the dedicated 2021 classification parser/profile
uv run python fetch_event_classifications.py --year 2021

# Scrape the dedicated 2022 classification parser/profile
uv run python fetch_event_classifications.py --year 2022

# Scrape the dedicated 2023 classification parser/profile
uv run python fetch_event_classifications.py --year 2023

# Scrape the dedicated 2024 classification parser/profile
uv run python fetch_event_classifications.py --year 2024

# Scrape the dedicated 2025 classification parser/profile explicitly
uv run python fetch_event_classifications.py --year 2025

# Custom output directory
uv run python scraper.py --output-dir my-docs
```

## Manual Trigger

You can manually trigger the scraper from the **Actions** tab > **Scrape FIA F1 Documents** > **Run workflow**.
