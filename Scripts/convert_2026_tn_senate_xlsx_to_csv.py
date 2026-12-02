#!/usr/bin/env python3
"""Convert official 2026 U.S. Senate precinct returns to OpenElections rows."""

import csv
from pathlib import Path

from openpyxl import load_workbook


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "Data" / "20261103ResultsbyPrecinct.xlsx"
DEST = ROOT / "Data" / "20261103__tn__general__senate__precinct.csv"
SEQ_DEST = ROOT / "Data" / "crosswalks" / "tn_2026_senate_precinct_prctseq.csv"
FIELDS = ("county", "precinct", "office", "district", "party", "candidate", "votes")


def main():
    book = load_workbook(SOURCE, read_only=True, data_only=True)
    rows = book.active.values
    header = next(rows)
    columns = {name: i for i, name in enumerate(header)}
    results = []
    sequences = set()
    raw_totals = {"Republican": 0, "Democratic": 0, "Other": 0}
    source_rows = 0
    for row in rows:
        if row[columns["OFFICENAME"]] != "United States Senate":
            continue
        source_rows += 1
        county = str(row[columns["COUNTY"]] or "").strip()
        precinct = str(row[columns["PRECINCT"]] or "").strip()
        prctseq = str(row[columns["PRCTSEQ"]] or "").strip().zfill(4)
        if not county or not precinct or not prctseq:
            raise ValueError(f"Incomplete Senate precinct identity: {county}, {precinct}, {prctseq}")
        sequences.add((county, precinct, prctseq))
        for i in range(1, 11):
            candidate = str(row[columns[f"RNAME{i}"]] or "").strip()
            votes = int(row[columns[f"PVTALLY{i}"]] or 0)
            if votes < 0:
                raise ValueError(f"Negative Senate votes: {county}, {precinct}, {candidate}")
            if not candidate or votes == 0:
                continue
            party = str(row[columns[f"PARTY{i}"]] or "").strip() or "Write-In"
            bucket = party if party in {"Republican", "Democratic"} else "Other"
            raw_totals[bucket] += votes
            results.append((county, precinct, "U.S. Senate", "", party, candidate, votes))
    results.sort(key=lambda row: (row[0].upper(), row[1].upper(), row[5].upper()))
    with DEST.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(FIELDS)
        for row in results:
            writer.writerow(row)
    with SEQ_DEST.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(("county", "precinct", "prctseq"))
        writer.writerows(sorted(sequences))
    print(f"{DEST.relative_to(ROOT)}: {len(results)} candidate rows from {source_rows} source rows")
    print(f"{SEQ_DEST.relative_to(ROOT)}: {len(sequences)} precinct identifiers")
    print(f"Party totals: {raw_totals}")


if __name__ == "__main__":
    main()
