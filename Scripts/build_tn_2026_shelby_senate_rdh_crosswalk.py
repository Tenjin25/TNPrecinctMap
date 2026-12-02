#!/usr/bin/env python3
"""Transfer Shelby 2024 RDH block Senate districts to identical 2026 precincts."""

import csv
import io
import re
import zipfile
from collections import Counter, defaultdict
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "Data"
OUTPUT = DATA / "crosswalks" / "tn_2026_shelby_senate_rdh_districts.csv"


def norm(value):
    return re.sub(r"[^A-Z0-9]+", " ", str(value).upper()).strip()


def main():
    with (DATA / "47_TN_SLDU22.txt").open(encoding="utf-8", newline="") as f:
        block_district = {row["GEOID"]: str(int(row["SLDUST"])) for row in csv.DictReader(f)}

    precinct_districts = defaultdict(set)
    district_2024_votes = defaultdict(Counter)
    with zipfile.ZipFile(DATA / "tn_2024_gen_2020_blocks_csv.zip") as archive:
        with io.TextIOWrapper(archive.open("tn_2024_gen_2020_blocks.csv"), encoding="utf-8-sig") as f:
            reader = csv.DictReader(f)
            uss_columns = [column for column in reader.fieldnames if column.startswith("G24USS")]
            senate_columns = [column for column in reader.fieldnames if column.startswith("GSU")]
            for row in reader:
                if row["COUNTYFP"] != "157":
                    continue
                explicit = Counter()
                for column in senate_columns:
                    votes = int(row[column] or 0)
                    if votes:
                        explicit[str(int(column[3:5]))] += votes
                district = max(explicit, key=explicit.get) if explicit else block_district.get(row["GEOID20"])
                if not district:
                    raise ValueError(f"Unassigned Shelby block {row['GEOID20']}")
                precinct = norm(row["PRECINCTID"].split("-:-", 1)[-1])
                precinct_districts[precinct].add(district)
                for column in uss_columns:
                    district_2024_votes[district][column[6]] += int(row[column] or 0)

    if district_2024_votes["31"]["D"] != 40103 or district_2024_votes["31"]["R"] != 59820:
        raise ValueError("2024 RDH block assignment does not reproduce published SD31 votes")
    split = {precinct: districts for precinct, districts in precinct_districts.items() if len(districts) != 1}
    if split:
        raise ValueError(f"Shelby precincts span multiple Senate districts: {split}")

    vtd_by_precinct = defaultdict(set)
    if OUTPUT.exists():
        # Keep the reviewed 2026 precinct identities stable on subsequent builds.
        with OUTPUT.open(encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                if row["county_norm"] == "SHELBY":
                    vtd_by_precinct[norm(row["precinct"])].add(row["vtd20"].zfill(6))
    else:
        with (DATA / "crosswalks" / "tn_precinct_to_vtd20_blockweighted_2024.csv").open(encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                if row["county_norm"] == "SHELBY":
                    vtd_by_precinct[norm(row["from_precinct_norm"])].add(row["dst_vtd20"].zfill(6))
    with (DATA / "crosswalks" / "tn_2026_senate_precinct_prctseq.csv").open(encoding="utf-8", newline="") as f:
        source_precincts = [row for row in csv.DictReader(f) if row["county"].upper() == "SHELBY"]
    output = []
    for row in source_precincts:
        precinct = norm(row["precinct"])
        districts = precinct_districts.get(precinct, set())
        vtds = vtd_by_precinct.get(precinct, set())
        if len(districts) != 1 or len(vtds) != 1:
            raise ValueError(f"Ambiguous Shelby match: {row['precinct']}, {districts}, {vtds}")
        output.append(("SHELBY", row["prctseq"], row["precinct"], next(iter(vtds)), next(iter(districts))))
    if len(output) != 142 or len({row[3] for row in output}) != 142:
        raise ValueError("Expected 142 unique Shelby precinct-to-VTD assignments")
    with OUTPUT.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(("county_norm", "prctseq", "precinct", "vtd20", "state_senate_district"))
        writer.writerows(sorted(output, key=lambda row: int(row[1])))
    print(f"{OUTPUT.relative_to(ROOT)}: {len(output)} exact precincts; 2024 SD31 D 40103, R 59820")


if __name__ == "__main__":
    main()
