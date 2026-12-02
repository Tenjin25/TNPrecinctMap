#!/usr/bin/env python3
"""Publish an isolated 2026 Senate build without replacing other contest files."""

import hashlib
import csv
import json
import os
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "Data"
BUILD = Path(os.environ.get("TNPRECINCTMAP_SENATE_BUILD_DIR", ROOT / ".tmp_2026_senate_build"))
SOURCE_URL = "https://sos-prod.tnsosgovfiles.com/s3fs-public/document/20261103ResultsbyPrecinct.xlsx"


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def merge_manifest(source, target, key):
    new_entries = read(source / "manifest.json")["files"]
    payload = read(target / "manifest.json")
    new_keys = {tuple(row.get(k) for k in key) for row in new_entries}
    payload["files"] = [row for row in payload["files"] if tuple(row.get(k) for k in key) not in new_keys]
    payload["files"].extend(new_entries)
    payload["files"].sort(key=lambda row: (row["contest_type"], row["year"], row.get("scope", "")))
    write(target / "manifest.json", payload)


def main():
    source_file = DATA / "20261103ResultsbyPrecinct.xlsx"
    contest_source = BUILD / "contests"
    contest_target = DATA / "contests"
    contest = read(contest_source / "us_senate_2026.json")
    contest["meta"].update({
        "source": "Tennessee Secretary of State, November 3 2026 general election results by precinct",
        "source_url": SOURCE_URL,
        "election_date": "2026-11-03",
        "geography": "precinct",
        "status": "Official precinct results",
        "unofficial": False,
    })
    write(contest_target / "us_senate_2026.json", contest)
    merge_manifest(contest_source, contest_target, ("contest_type", "year"))

    for subdir, names in (
        ("district_contests", ["congressional", "state_house", "state_senate"]),
        ("district_contests_2026", ["congressional"]),
    ):
        src = BUILD / subdir
        dst = DATA / subdir
        for scope in names:
            filename = f"{scope}_us_senate_2026.json"
            payload = read(src / filename)
            payload["meta"]["source_url"] = SOURCE_URL
            if subdir == "district_contests" and scope == "state_senate":
                payload["meta"]["shelby_rdh_crosswalk"] = "Data/crosswalks/tn_2026_shelby_senate_rdh_districts.csv"
            if subdir == "district_contests" and scope == "state_house":
                payload["meta"]["urban_precinct_method"] = "2024 Tennessee House precinct ballot districts transferred to matching 2026 Senate precincts in 13 urban counties"
            write(dst / filename, payload)
        merge_manifest(src, dst, ("scope", "contest_type", "year"))

    with (DATA / "crosswalks" / "tn_2026_senate_precinct_prctseq.csv").open(encoding="utf-8", newline="") as f:
        source_rows = list(csv.DictReader(f))
    source_precincts = {(row["county"], row["prctseq"]) for row in source_rows}
    fallback_votes = sum(int(row["total_votes"]) for row in contest["rows"] if " - UNM-" in row["county"])
    total_votes = sum(int(row["total_votes"]) for row in contest["rows"])
    report = {
        "source_url": SOURCE_URL,
        "source_sha256": hashlib.sha256(source_file.read_bytes()).hexdigest(),
        "source_precincts": len(source_precincts),
        "county_count": len({county for county, _ in source_precincts}),
        "source_totals": {field: sum(int(row[field]) for row in contest["rows"]) for field in ("dem_votes", "rep_votes", "other_votes", "total_votes")},
        "mapped_vtd_votes": total_votes - fallback_votes,
        "fallback_vtd_votes": fallback_votes,
        "district_2022_line_coverage": {scope: read(DATA / "district_contests" / f"{scope}_us_senate_2026.json")["meta"] for scope in ("congressional", "state_house", "state_senate")},
        "district_2026_line_coverage": read(DATA / "district_contests_2026" / "congressional_us_senate_2026.json")["meta"],
        "shelby_state_senate_crosswalk": {
            "path": "Data/crosswalks/tn_2026_shelby_senate_rdh_districts.csv",
            "method": "2024 RDH 2020-block precinct-to-district assignment transferred to unchanged 2026 Shelby precincts",
            "matched_precincts": 142,
            "sd31_2026": read(DATA / "district_contests" / "state_senate_us_senate_2026.json")["general"]["results"]["31"],
        },
        "urban_state_house_precincts": {
            "method": "2024 Tennessee House district ballot weights transferred by matching county, precinct sequence, and precinct name; geographic fallback for changed precincts",
            "counties": ["Blount", "Davidson", "Hamilton", "Knox", "Maury", "Montgomery", "Rutherford", "Shelby", "Sullivan", "Sumner", "Washington", "Williamson", "Wilson"],
        },
    }
    write(DATA / "reports" / "tn_2026_senate_precinct_import.json", report)
    print(json.dumps({"rows": len(contest["rows"]), "totals": report["source_totals"]}, indent=2))


if __name__ == "__main__":
    main()
