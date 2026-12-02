#!/usr/bin/env python3
"""Build TN contest slices for county/precinct centroid and district views.

Produces:
  - Data/contests/*.json + manifest.json
  - Data/district_contests/*.json + manifest.json
"""

from __future__ import annotations

import csv
import json
import os
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from difflib import SequenceMatcher
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, Optional, Tuple

try:
    import geopandas as gpd
except ModuleNotFoundError:
    gpd = None


ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "Data"
CONTESTS_DIR = Path(
    os.environ.get("TNPRECINCTMAP_CONTESTS_DIR", str(DATA_DIR / "contests"))
).resolve()
DISTRICT_DIR = Path(
    os.environ.get("TNPRECINCTMAP_DISTRICT_CONTESTS_DIR", str(DATA_DIR / "district_contests"))
).resolve()
DISTRICT_CALIBRATION_OVERRIDES = DISTRICT_DIR / "calibration_overrides.json"
AUDIT_PATH = Path(
    os.environ.get(
        "TNPRECINCTMAP_AUDIT_PATH",
        str(DATA_DIR / "reports" / "tn_election_reconciliation_audit.json"),
    )
).resolve()


COUNTY_PLUS_PRECINCT_CONTESTS = {"president", "us_senate", "governor"}
DISTRICT_SCOPE_BY_OFFICE_CONTEST = {
    "us_house": "congressional",
    "state_house": "state_house",
    "state_senate": "state_senate",
}
STATEWIDE_DISTRICT_SCOPES = ("congressional", "state_house", "state_senate")
OVERLAP_MIN_SRC_WEIGHT = 0.001
SMALL_UNMAPPED_ROW_VOTE_FALLBACK_MAX = 2000.0
PRECINCT_OVERLAY_GEOJSON = DATA_DIR / "tn_voting_precincts.geojson"
PRCTSEQ_TO_VTD20_OVERRIDES_CSV = DATA_DIR / "crosswalks" / "tn_prctseq_to_vtd20_overrides.csv"
VTD10_SHAPEFILE_ZIP = DATA_DIR / "tl_2012_47_vtd10.zip"
VTD00_COUNTY_ZIP_DIR = DATA_DIR / "tiger2008_vtd00_counties"
VTD20_NAME_ZIP = DATA_DIR / "tl_2020_47_vtd20.zip"
DRA_VTD20_CATALOG_CSV = DATA_DIR / "crosswalks" / "tn_blockassign_vtd_with_names.csv"
CONGRESSIONAL_DISTRICT_GEOJSON = DATA_DIR / "tl_2022_47_cd118.geojson"
STATE_HOUSE_DISTRICT_GEOJSON = DATA_DIR / "tl_2022_47_sldl.geojson"
STATE_SENATE_DISTRICT_GEOJSON = DATA_DIR / "tl_2022_47_sldu.geojson"
COUNTY_GEOJSON = DATA_DIR / "tl_2020_47_county20.geojson"
DISTRICT_SPLIT_OVERRIDES_CSV = DATA_DIR / "crosswalks" / "tn_district_split_overrides.csv"
# Match NCPrecinctMap's legislative county-component treatment. A 99.9%-dominant
# county is an exact whole-county component; contacts at or below 0.1% are slivers.
LEGISLATIVE_COUNTY_CLUSTER_THRESHOLD = 0.999
LEGISLATIVE_COUNTY_SLIVER_THRESHOLD = 0.001
LEGACY_PRECINCT_VTD20_OVERRIDES: Dict[Tuple[str, str], str] = {
    ("TIPTON", "NE COVINGTON"): "008708",
    ("TIPTON", "SE COVINGTON"): "008705",
    ("TIPTON", "SW TIPTON"): "008706",
    ("TIPTON", "S W TIPTON"): "008706",
    ("BLOUNT", "WM BLOUNT MIDDLE"): "000419",
}
# Previously Knox ("093") was disabled due to unreliable PRCTSEQ->VTD offset jumps.
# Offset inference now prefers offsets supported by exact PRCTSEQ->VTD matches (when
# available), which is safer and reduces the need for a hard disable.
PRCTSEQ_OFFSET_DISABLED_COUNTYFPS: set = set()
FORCE_OVERLAP_2024_DISTRICTS: Dict[str, set] = {
    # Use geometry/overlap-based allocation for selected 2024 legislative districts.
    "state_senate": set(),
}
# For selected counties, derive 2024 state-senate allocations from 2024 state-house
# PRCTSEQ splits (via house->senate overlap) when direct senate PRCTSEQ weights are
# missing (staggered-election districts).
DERIVE_STATE_SENATE_2024_FROM_STATE_HOUSE_COUNTYFPS = {"157"}  # Shelby (SD-31)
# In selected urban counties, overlap-based VTD splits can leak too much vote share
# across neighboring districts. When enabled, assign overlap rows to the dominant
# district instead of fractional splitting.
OVERLAP_DOMINANT_ASSIGN_COUNTYFPS: Dict[str, set] = {
    # Disabled by default; enable per-scope/county to reduce fractional leakage.
    "state_house": {"065"},  # Hamilton: HD-28/HD-30 boundary sliver leakage
}
OVERLAP_DOMINANT_MIN_SHARE = 0.5


def norm_space(s: str) -> str:
    return re.sub(r"\s+", " ", (s or "").strip())


def norm_text(s: str) -> str:
    s = norm_space(s).upper()
    s = re.sub(r"[^A-Z0-9 ]+", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def norm_county(county: str) -> str:
    return norm_text(county)


def norm_precinct_name(precinct: str) -> str:
    return norm_text(precinct)


def parse_votes(value) -> int:
    if value is None:
        return 0
    s = str(value).strip().replace(",", "")
    if not s:
        return 0
    try:
        return int(round(float(s)))
    except ValueError:
        return 0


def party_bucket(party_raw: str) -> str:
    p = norm_space((party_raw or "")).upper()
    if not p or p in {"NA", "N/A"}:
        return "OTHER"
    if p in {"D", "DEM", "DEMOCRAT", "DEMOCRATIC"} or p.startswith("DEMOCRAT"):
        return "DEM"
    if p in {"R", "REP", "REPUBLICAN"} or p.startswith("REPUBLICAN"):
        return "REP"
    return "OTHER"


def is_known_party_label(party_raw: str) -> bool:
    p = norm_space((party_raw or "")).upper()
    return (
        not p
        or p in {
            "D",
            "DEM",
            "DEMOCRAT",
            "DEMOCRATIC",
            "R",
            "REP",
            "REPUBLICAN",
            "I",
            "IND",
            "INDEPENDENT",
            "OTH",
            "OTHER",
            "NA",
            "N/A",
            "WRITE-IN",
            "WRITE IN",
            "WRITEIN",
            "CONSTITUTION",
            "GREEN",
        }
    )


def normalize_party_candidate(party_raw: str, candidate_raw: str) -> Tuple[str, str]:
    """Recover rows where Tennessee exports put write-in candidate names in party."""
    party = norm_space(party_raw)
    candidate = norm_space(candidate_raw)
    cand_norm = candidate.upper()
    if cand_norm in {"WRITE-IN", "WRITE IN", "WRITEIN"} and party and not is_known_party_label(party):
        return "Write-In", party
    return party, candidate


def infer_contest_type(office_raw: str) -> Optional[str]:
    o = norm_space(office_raw).upper()
    if not o:
        return None
    if "PRESIDENT" in o:
        return "president"
    if "GOVERNOR" in o and "LIEUTENANT" not in o:
        return "governor"
    if "U.S. SENATE" in o or "UNITED STATES SENATE" in o:
        return "us_senate"
    if "U.S. HOUSE" in o or "UNITED STATES HOUSE OF REPRESENTATIVES" in o:
        return "us_house"
    if (
        "STATE HOUSE" in o
        or "STATE REPRESENTATIVE" in o
        or "TENNESSEE HOUSE OF REPRESENTATIVES" in o
    ):
        return "state_house"
    if "STATE SENATE" in o or "TENNESSEE SENATE" in o:
        return "state_senate"
    return None


def parse_district(district_raw: str, office_raw: str) -> Optional[str]:
    d = norm_space(district_raw).upper()
    if d and d not in {"NA", "N/A", "NONE"}:
        m = re.search(r"(\d+)", d)
        if m:
            return str(int(m.group(1)))

    o = norm_space(office_raw)
    m2 = re.search(r"[Dd]istrict\s+(\d+)", o)
    if m2:
        return str(int(m2.group(1)))
    return None


def is_non_geographic_precinct_name(precinct_raw: str) -> bool:
    p = norm_space(precinct_raw).upper()
    if not p:
        return True
    # Davidson's historical AIS rows are countywide alternate/in-person voting
    # buckets, not mappable election-day precincts.
    if p == "AIS":
        return True
    checks = (
        "ABSENTEE",
        "ABS ",
        " ABS",
        "PROVISIONAL",
        "EARLY",
        "ELECTION COMM",
        "ELECTION COMMISSION",
        "MAIL",
        "CURBSIDE",
        "SATELLITE",
        "MILITARY",
        "OVERSEAS",
        "PAPER BALLOT",
        "PROPERTY OWNER",
        "NURSING HOME",
        "VOTE CENTER",
        "VOTECENTER",
        "ONE STOP",
        "ALL COUNTY",
    )
    if any(x in p for x in checks):
        return True
    if p in {"EV", "TRANS"}:
        return True
    if p.startswith("OS"):
        return True
    return False


def is_unmapped_non_geo_bucket(code_raw: str) -> bool:
    """Detect UNM-* labels that are administrative/non-precinct vote buckets."""
    s = norm_space(code_raw).upper()
    if s.startswith("UNM-"):
        s = s[4:]
    s = s.replace("_", " ")
    if not s:
        return False
    checks = (
        "ELECTION COMM",
        "ELECTION COMMISSION",
        "SAFETY PRECINCT",
        "ABSENTEE",
        "SATELLITE",
        "MILITARY",
        "OVERSEAS",
        "PAPER BALLOT",
        "PROPERTY OWNER",
        "NURSING HOME",
        "CURBSIDE",
        "PROVISIONAL",
    )
    if any(x in s for x in checks):
        return True
    if re.search(r"\bEV\b", s):
        return True
    if re.search(r"\bABS\b", s):
        return True
    return False


@dataclass
class Totals:
    dem: float = 0.0
    rep: float = 0.0
    other: float = 0.0
    dem_cands: Counter = field(default_factory=Counter)
    rep_cands: Counter = field(default_factory=Counter)

    def add(self, party: str, candidate: str, votes: float) -> None:
        if votes <= 0:
            return
        cand = norm_space(candidate)
        if party == "DEM":
            self.dem += votes
            if cand:
                self.dem_cands[cand] += votes
        elif party == "REP":
            self.rep += votes
            if cand:
                self.rep_cands[cand] += votes
        else:
            self.other += votes

    def rounded(self) -> Tuple[int, int, int]:
        return int(round(self.dem)), int(round(self.rep)), int(round(self.other))

    def as_precinct_row(self, label: str) -> dict:
        dem, rep, other = self.rounded()
        total = dem + rep + other
        margin_votes = rep - dem
        margin_pct = (margin_votes / total * 100.0) if total else 0.0
        winner = "REP" if margin_votes > 0 else ("DEM" if margin_votes < 0 else "TIE")
        dem_cand = self.dem_cands.most_common(1)[0][0] if self.dem_cands else ""
        rep_cand = self.rep_cands.most_common(1)[0][0] if self.rep_cands else ""
        return {
            "county": label,
            "dem_votes": dem,
            "rep_votes": rep,
            "other_votes": other,
            "total_votes": total,
            "dem_candidate": dem_cand,
            "rep_candidate": rep_cand,
            "margin": margin_votes,
            "margin_pct": round(margin_pct, 4),
            "winner": winner,
            "color": "",
        }

    def as_district_result(self) -> dict:
        dem, rep, other = self.rounded()
        total = dem + rep + other
        margin_votes = rep - dem
        margin_pct = (margin_votes / total * 100.0) if total else 0.0
        winner = "REP" if margin_votes > 0 else ("DEM" if margin_votes < 0 else "TIE")
        dem_cand = self.dem_cands.most_common(1)[0][0] if self.dem_cands else ""
        rep_cand = self.rep_cands.most_common(1)[0][0] if self.rep_cands else ""
        return {
            "dem_votes": dem,
            "rep_votes": rep,
            "other_votes": other,
            "total_votes": total,
            "dem_candidate": dem_cand,
            "rep_candidate": rep_cand,
            "margin": margin_votes,
            "margin_pct": round(margin_pct, 4),
            "winner": winner,
        }


PARTY_FIELDS = ("dem_votes", "rep_votes", "other_votes")


def refresh_result_row(row: dict) -> None:
    dem = int(row.get("dem_votes", 0) or 0)
    rep = int(row.get("rep_votes", 0) or 0)
    other = int(row.get("other_votes", 0) or 0)
    total = dem + rep + other
    margin = rep - dem
    row["total_votes"] = total
    row["margin"] = margin
    row["margin_pct"] = round((margin / total * 100.0) if total else 0.0, 4)
    row["winner"] = "REP" if margin > 0 else ("DEM" if margin < 0 else "TIE")


def allocate_integer_target(target: int, weights: List[float]) -> List[int]:
    """Largest-remainder allocation that conserves an integer target exactly."""
    if not weights:
        return []
    clean = [max(0.0, float(w)) for w in weights]
    total = sum(clean)
    if total <= 0:
        clean = [1.0] * len(clean)
        total = float(len(clean))
    exact = [float(target) * w / total for w in clean]
    out = [int(v) for v in exact]
    remainder = int(target) - sum(out)
    order = sorted(
        range(len(out)),
        key=lambda i: (exact[i] - out[i], -i),
        reverse=True,
    )
    for i in order[:remainder]:
        out[i] += 1
    return out


def reconcile_county_rows(
    row_map: Dict[str, dict],
    county_targets: Dict[str, Dict[str, int]],
    contest_type: str,
    year: int,
) -> Tuple[List[dict], List[dict]]:
    """Reconcile mapped precinct rows to county certified party targets."""
    audits: List[dict] = []
    fallbacks: List[dict] = []
    rows_by_county: Dict[str, List[dict]] = defaultdict(list)
    for label, row in row_map.items():
        county = norm_county(label.split(" - ", 1)[0])
        rows_by_county[county].append(row)

    for county, targets in sorted(county_targets.items()):
        rows = rows_by_county.get(county, [])
        initial = {field: sum(int(r.get(field, 0) or 0) for r in rows) for field in PARTY_FIELDS}
        flags: List[str] = []
        coverage = {
            field: ((initial[field] / targets[field]) if targets[field] else (1.0 if initial[field] == 0 else float("inf")))
            for field in PARTY_FIELDS
        }
        dem_cov = coverage["dem_votes"]
        rep_cov = coverage["rep_votes"]
        if dem_cov != float("inf") and rep_cov != float("inf") and abs(dem_cov - rep_cov) > 0.05:
            flags.append("major_party_coverage_gap_gt_5pp")
        if (targets["dem_votes"] > 0 and dem_cov < 0.5) or (targets["rep_votes"] > 0 and rep_cov < 0.5):
            flags.append("implausibly_low_major_party_coverage")
        if any(
            initial[field] > targets[field]
            and (initial[field] - targets[field]) > max(2, int(round(targets[field] * 0.0005)))
            for field in PARTY_FIELDS
        ):
            flags.append("mapped_exceeds_certified")
        target_total = sum(targets.values())
        if target_total and targets["other_votes"] / target_total > 0.10:
            flags.append("unusually_large_other_vote_share")
        if not rows and target_total:
            flags.append("unresolved_county_geography")
            audits.append({
                "contest_type": contest_type,
                "year": year,
                "county": county,
                "source_totals": dict(targets),
                "initial_mapped_totals": initial,
                "certified_targets": dict(targets),
                "adjustment_factors": {},
                "residual_allocations": [],
                "final_totals": initial,
                "flags": flags,
            })
            continue

        residuals: List[dict] = []
        factors: Dict[str, Optional[float]] = {}
        for field in PARTY_FIELDS:
            target = int(targets[field])
            mapped = int(initial[field])
            factors[field] = (target / mapped) if mapped else None
            observed = [int(r.get(field, 0) or 0) for r in rows]
            if mapped > target:
                allocation = allocate_integer_target(target, observed)
                method = "party_specific_contraction"
                for row, votes in zip(rows, allocation):
                    row[field] = votes
            elif mapped < target:
                residual = target - mapped
                weights = [float(v) for v in observed]
                method = "party_specific_observed_weights"
                if sum(weights) <= 0:
                    weights = [float(r.get("total_votes", 0) or 0) for r in rows]
                    method = "same_county_turnout_weights"
                    if sum(weights) <= 0:
                        weights = [1.0 if re.search(r" - \d+$", str(r.get("county", ""))) else 0.0 for r in rows]
                        method = "same_county_equal_geographic_weights"
                        if sum(weights) <= 0:
                            weights = [1.0] * len(rows)
                            method = "same_county_equal_all_rows"
                    fallbacks.append({
                        "contest_type": contest_type,
                        "year": year,
                        "county": county,
                        "party_field": field,
                        "votes": residual,
                        "method": method,
                    })
                additions = allocate_integer_target(residual, weights)
                for row, base, extra in zip(rows, observed, additions):
                    row[field] = base + extra
                residuals.append({
                    "party_field": field,
                    "votes": residual,
                    "method": method,
                })
        for row in rows:
            refresh_result_row(row)
        final = {field: sum(int(r.get(field, 0) or 0) for r in rows) for field in PARTY_FIELDS}
        audits.append({
            "contest_type": contest_type,
            "year": year,
            "county": county,
            "source_totals": dict(targets),
            "initial_mapped_totals": initial,
            "certified_targets": dict(targets),
            "coverage": {k: (None if v == float("inf") else round(v, 8)) for k, v in coverage.items()},
            "adjustment_factors": {k: (None if v is None else round(v, 10)) for k, v in factors.items()},
            "residual_allocations": residuals,
            "final_totals": final,
            "flags": flags,
        })
    return audits, fallbacks


def reconcile_district_results(results: Dict[str, dict], targets: Dict[str, int]) -> dict:
    """Force district sums to statewide party targets while preserving each party pattern."""
    before = {field: sum(int(r.get(field, 0) or 0) for r in results.values()) for field in PARTY_FIELDS}
    districts = sorted(results, key=lambda d: int(d))
    for field in PARTY_FIELDS:
        allocation = allocate_integer_target(
            int(targets[field]),
            [float(results[d].get(field, 0) or 0) for d in districts],
        )
        for district, votes in zip(districts, allocation):
            results[district][field] = votes
    for row in results.values():
        refresh_result_row(row)
    after = {field: sum(int(r.get(field, 0) or 0) for r in results.values()) for field in PARTY_FIELDS}
    return {
        "before": before,
        "targets": dict(targets),
        "after": after,
        "adjustment_factors": {
            field: (round(targets[field] / before[field], 10) if before[field] else None)
            for field in PARTY_FIELDS
        },
    }


def load_district_result_overrides() -> Dict[Tuple[str, str, int, str], dict]:
    """Load per-district result overrides from Data/district_contests/calibration_overrides.json."""
    path = DISTRICT_CALIBRATION_OVERRIDES
    if not path.exists():
        return {}
    with path.open("r", encoding="utf-8") as f:
        try:
            payload = json.load(f)
        except json.JSONDecodeError:
            return {}

    # Keep overrides opt-in to avoid accidentally baking manual calibration into outputs.
    if not isinstance(payload, dict) or payload.get("enabled") is not True:
        return {}
    rows = payload.get("overrides", [])
    out: Dict[Tuple[str, str, int, str], dict] = {}
    for r in rows:
        if not isinstance(r, dict):
            continue
        scope = norm_space(str(r.get("scope", "")))
        contest_type = norm_space(str(r.get("contest_type", "")))
        try:
            year = int(r.get("year", 0) or 0)
        except (TypeError, ValueError):
            year = 0
        district = normalize_district_code(r.get("district", ""))
        if not (scope and contest_type and year and district):
            continue
        out[(scope, contest_type, year, str(int(district)))] = dict(r)
    return out


def district_result_from_override(override: dict, fallback_totals: Optional[Totals]) -> dict:
    """Build a district result row from override votes with optional candidate fallback."""
    dem_votes = int(override.get("dem_votes", 0) or 0)
    rep_votes = int(override.get("rep_votes", 0) or 0)
    other_votes = int(override.get("other_votes", 0) or 0)
    total_votes = dem_votes + rep_votes + other_votes
    margin_votes = rep_votes - dem_votes
    margin_pct = (margin_votes / total_votes * 100.0) if total_votes else 0.0
    winner = "REP" if margin_votes > 0 else ("DEM" if margin_votes < 0 else "TIE")

    dem_candidate = norm_space(str(override.get("dem_candidate", "")))
    rep_candidate = norm_space(str(override.get("rep_candidate", "")))
    if not dem_candidate and fallback_totals and fallback_totals.dem_cands:
        dem_candidate = fallback_totals.dem_cands.most_common(1)[0][0]
    if not rep_candidate and fallback_totals and fallback_totals.rep_cands:
        rep_candidate = fallback_totals.rep_cands.most_common(1)[0][0]

    return {
        "dem_votes": dem_votes,
        "rep_votes": rep_votes,
        "other_votes": other_votes,
        "total_votes": total_votes,
        "dem_candidate": dem_candidate,
        "rep_candidate": rep_candidate,
        "margin": margin_votes,
        "margin_pct": round(margin_pct, 4),
        "winner": winner,
    }


def maybe_apply_overlap_dominant_assignment(
    scope: str,
    county_fp: str,
    year: int,
    source: str,
    allocs: List[Tuple[str, float]],
) -> List[Tuple[str, float]]:
    """Optionally collapse overlap allocations to a single dominant district."""
    if not source.startswith("overlay_") or not allocs:
        return allocs
    counties = OVERLAP_DOMINANT_ASSIGN_COUNTYFPS.get(scope, set())
    if county_fp not in counties:
        return allocs
    allocs_sorted = sorted(allocs, key=lambda x: float(x[1]), reverse=True)
    top_district, top_share = allocs_sorted[0]
    min_share = OVERLAP_DOMINANT_MIN_SHARE
    # Historical elections are mapped onto modern district/precinct boundaries.
    # In selected counties this can produce noticeable sliver leakage across a
    # neighboring district. Use a slightly more aggressive collapse threshold
    # for pre-redistricting years to keep the visualization stable.
    if scope == "state_house" and county_fp == "065" and int(year) < 2022:
        min_share = min(min_share, 0.35)
    if float(top_share) < float(min_share):
        return allocs
    return [(str(top_district), 1.0)]


def iter_standard_rows(path: Path, year: int) -> Iterator[dict]:
    precinct_sequences = {}
    if year == 2026 and path.name == "20261103__tn__general__senate__precinct.csv":
        sequence_path = DATA_DIR / "crosswalks" / "tn_2026_senate_precinct_prctseq.csv"
        with sequence_path.open("r", encoding="utf-8-sig", newline="") as sequence_file:
            for item in csv.DictReader(sequence_file):
                key = (norm_county(item["county"]), norm_precinct_name(item["precinct"]))
                value = norm_space(item["prctseq"])
                if key in precinct_sequences and precinct_sequences[key] != value:
                    precinct_sequences[key] = ""
                elif key not in precinct_sequences:
                    precinct_sequences[key] = value
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for r in reader:
            party, candidate = normalize_party_candidate(r.get("party", ""), r.get("candidate", ""))
            yield {
                "year": year,
                "county": r.get("county", ""),
                "precinct": r.get("precinct", ""),
                "office": r.get("office", ""),
                "district": r.get("district", ""),
                "party": party,
                "candidate": candidate,
                "votes": parse_votes(r.get("votes")),
                "prctseq": precinct_sequences.get((norm_county(r.get("county", "")), norm_precinct_name(r.get("precinct", ""))), ""),
            }


def iter_2024_rows(path: Path, year: int) -> Iterator[dict]:
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for r in reader:
            county = r.get("COUNTY", "")
            precinct = r.get("PRECINCT", "")
            prctseq = norm_space(r.get("PRCTSEQ", ""))
            office = r.get("OFFICENAME", "")
            district = ""
            m = re.search(r"[Dd]istrict\s+(\d+)", norm_space(office))
            if m:
                district = str(int(m.group(1)))
            for i in range(1, 11):
                cand = r.get(f"RNAME{i}", "")
                party = r.get(f"PARTY{i}", "")
                votes = parse_votes(r.get(f"PVTALLY{i}"))
                if not cand and votes <= 0:
                    continue
                yield {
                    "year": year,
                    "county": county,
                    "precinct": precinct,
                    "office": office,
                    "district": district,
                    "party": party,
                    "candidate": cand,
                    "votes": votes,
                    "prctseq": prctseq,
                }


def iter_all_rows(csv_files: List[Path]) -> Iterator[dict]:
    for path in csv_files:
        year = int(path.name[:4])
        if year == 2024:
            yield from iter_2024_rows(path, year)
        else:
            yield from iter_standard_rows(path, year)


def write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def load_county_maps() -> Tuple[Dict[str, str], Dict[str, str]]:
    """Return (county_norm -> countyfp, countyfp -> county_norm)."""
    county_geojson = DATA_DIR / "tl_2020_47_county20.geojson"
    if not county_geojson.exists():
        raise FileNotFoundError("Missing Data/tl_2020_47_county20.geojson")
    with county_geojson.open("r", encoding="utf-8") as f:
        gj = json.load(f)
    norm_to_fp = {}
    fp_to_norm = {}
    for feat in gj.get("features", []):
        p = feat.get("properties", {})
        fp = str(p.get("COUNTYFP20", "")).zfill(3)
        nm = norm_county(p.get("NAME20", ""))
        if fp and nm:
            norm_to_fp[nm] = fp
            fp_to_norm[fp] = nm
    return norm_to_fp, fp_to_norm


def load_precinct_overlay_labels_by_county() -> Dict[str, List[str]]:
    """Return county_norm -> sorted list of canonical precinct labels from overlay geometry."""
    if not PRECINCT_OVERLAY_GEOJSON.exists():
        raise FileNotFoundError("Missing Data/tn_voting_precincts.geojson")
    with PRECINCT_OVERLAY_GEOJSON.open("r", encoding="utf-8") as f:
        gj = json.load(f)

    out: Dict[str, set] = defaultdict(set)
    for feat in gj.get("features", []):
        props = feat.get("properties", {})
        county_norm = norm_county(props.get("county_norm", ""))
        prec_id_raw = norm_space(str(props.get("prec_id", "")))
        if not county_norm or not prec_id_raw:
            continue
        prec_id = prec_id_raw.zfill(6) if prec_id_raw.isdigit() else prec_id_raw
        out[county_norm].add(f"{county_norm} - {prec_id}")

    return {county_norm: sorted(labels) for county_norm, labels in out.items()}


def load_precinct_to_2024_map() -> Dict[Tuple[int, str, str], str]:
    """Map (from_year, county_norm, from_precinct_norm) -> 2024 PRCTSEQ (zfill 6)."""
    path = DATA_DIR / "crosswalks" / "tn_precinct_to_2024.csv"
    out: Dict[Tuple[int, str, str], str] = {}
    if not path.exists():
        return out
    with path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for r in reader:
            from_year = int(r.get("from_year", "0") or 0)
            county_norm = norm_county(r.get("county_norm", ""))
            from_precinct_norm = norm_precinct_name(r.get("from_precinct_norm", ""))
            prct = norm_space(r.get("to_prctseq_2024", ""))
            if not (from_year and county_norm and from_precinct_norm and prct):
                continue
            out[(from_year, county_norm, from_precinct_norm)] = prct.zfill(6)
    for key, prct in load_numeric_precinct_to_2024_bootstrap_overrides().items():
        out.setdefault(key, prct)
    return out


def load_numeric_precinct_to_2024_bootstrap_overrides() -> Dict[Tuple[int, str, str], str]:
    """Promote stable numeric-label matches from the existing low-confidence report.

    Tennessee's 2022 file includes many opaque numeric precinct labels that are
    county-local rather than human-readable names. The crosswalk builder already
    resolves many of those rows to a single 2024 PRCTSEQ, but because the text
    similarity is poor they remain marked low-confidence. Reuse those county-local
    one-to-one mappings as explicit downstream overrides so contest rebuilding no
    longer depends on fuzzy name recovery for those rows.
    """
    path = DATA_DIR / "crosswalks" / "tn_precinct_to_vtd20_blockweighted_2022_low_confidence.csv"
    out: Dict[Tuple[int, str, str], str] = {}
    grouped_codes: Dict[Tuple[int, str, str], set] = defaultdict(set)
    if not path.exists():
        return out

    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for r in reader:
            try:
                from_year = int(r.get("from_year", "0") or 0)
            except ValueError:
                continue
            county_norm = norm_county(r.get("county_norm", ""))
            precinct_norm = norm_precinct_name(r.get("from_precinct_norm", ""))
            src_vtdst = norm_space(r.get("src_vtdst", ""))
            if from_year != 2022:
                continue
            if not (county_norm and precinct_norm and precinct_norm.isdigit() and src_vtdst and src_vtdst.isdigit()):
                continue
            grouped_codes[(from_year, county_norm, precinct_norm)].add(src_vtdst.zfill(6))

    for key, codes in grouped_codes.items():
        if len(codes) == 1:
            out[key] = next(iter(codes))
    return out


def load_blockweighted_strict_to_vtd20_map() -> Dict[Tuple[int, str, str], str]:
    """Map (from_year, county_norm, from_precinct_norm) -> VTD20 from strict blockweighted crosswalks.

    Uses the highest-weight row per key from files:
      Data/crosswalks/tn_precinct_to_vtd20_blockweighted_<year>_strict.csv
    """
    out: Dict[Tuple[int, str, str], str] = {}
    best_w: Dict[Tuple[int, str, str], float] = {}
    for path in sorted((DATA_DIR / "crosswalks").glob("tn_precinct_to_vtd20_blockweighted_*_strict.csv")):
        with path.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            for r in reader:
                year = int(r.get("from_year", "0") or 0)
                county_norm = norm_county(r.get("county_norm", ""))
                precinct_norm = norm_precinct_name(r.get("from_precinct_norm", ""))
                dst = norm_space(r.get("dst_vtd20", ""))
                try:
                    w = float(r.get("weight", "0") or 0.0)
                except ValueError:
                    w = 0.0
                if not (year and county_norm and precinct_norm and dst and dst.isdigit()):
                    continue
                key = (year, county_norm, precinct_norm)
                if key not in out or w > best_w.get(key, -1.0):
                    out[key] = dst.zfill(6)
                    best_w[key] = w
    return out


def load_blockweighted_weighted_to_vtd20_map() -> Dict[Tuple[int, str, str], List[Tuple[str, float]]]:
    """Map (from_year, county_norm, from_precinct_norm) -> weighted VTD20 rows.

    Uses the base year-level crosswalks:
      Data/crosswalks/tn_precinct_to_vtd20_blockweighted_<year>.csv
    """
    raw: Dict[Tuple[int, str, str], Dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for path in sorted((DATA_DIR / "crosswalks").glob("tn_precinct_to_vtd20_blockweighted_[0-9][0-9][0-9][0-9].csv")):
        with path.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            for r in reader:
                try:
                    year = int(r.get("from_year", "0") or 0)
                except ValueError:
                    continue
                county_norm = norm_county(r.get("county_norm", ""))
                precinct_norm = norm_precinct_name(r.get("from_precinct_norm", ""))
                dst = norm_space(r.get("dst_vtd20", ""))
                try:
                    w = float(r.get("weight", "0") or 0.0)
                except ValueError:
                    w = 0.0
                if not (year and county_norm and precinct_norm and dst and dst.isdigit() and w > 0):
                    continue
                raw[(year, county_norm, precinct_norm)][dst.zfill(6)] += float(w)

    out: Dict[Tuple[int, str, str], List[Tuple[str, float]]] = {}
    for key, dst_map in raw.items():
        total = float(sum(dst_map.values()))
        if total <= 0:
            continue
        out[key] = sorted(
            ((dst, float(w) / total) for dst, w in dst_map.items() if float(w) > 0),
            key=lambda x: x[1],
            reverse=True,
        )
    return out


def build_precinct_split_key_maps(
    to2024: Dict[Tuple[int, str, str], str],
) -> Tuple[Dict[Tuple[int, str, str], str], Dict[Tuple[str, str], str]]:
    """Build unique precinct-key lookup maps from strict precinct->2024 mappings."""
    by_year_raw: Dict[Tuple[int, str, str], set] = defaultdict(set)
    any_year_raw: Dict[Tuple[str, str], set] = defaultdict(set)

    for (year, county_norm, from_precinct_norm), code in to2024.items():
        norm_code = norm_space(code).zfill(6)
        if not norm_code or not norm_code.isdigit():
            continue
        keys = [
            k
            for k in extract_precinct_name_keys(from_precinct_norm)
            if is_strong_crosswalk_split_key(k)
        ]
        for key in keys:
            by_year_raw[(int(year), county_norm, key)].add(norm_code)
            any_year_raw[(county_norm, key)].add(norm_code)

    by_year = {
        k: next(iter(v))
        for k, v in by_year_raw.items()
        if len(v) == 1
    }
    any_year = {
        k: next(iter(v))
        for k, v in any_year_raw.items()
        if len(v) == 1
    }
    return by_year, any_year


def build_precinct_fuzzy_candidates(
    to2024: Dict[Tuple[int, str, str], str],
) -> Dict[str, List[Tuple[str, str]]]:
    """Build county-level candidate list for fuzzy precinct -> 2024 PRCTSEQ fallback."""
    raw: Dict[str, set] = defaultdict(set)
    for (_year, county_norm, from_precinct_norm), code in to2024.items():
        c = norm_county(county_norm)
        p = norm_precinct_name(from_precinct_norm)
        prct = norm_space(code).zfill(6)
        if not (c and p and prct and prct.isdigit()):
            continue
        raw[c].add((p, prct))
    return {
        county: sorted(items)
        for county, items in raw.items()
        if items
    }


def fuzzy_precinct_tokens(raw: str) -> set:
    s = norm_precinct_name(raw)
    if not s:
        return set()
    tokens = [t for t in re.findall(r"[A-Z0-9]+", s) if t]
    drop = {"PRECINCT", "VOTE", "VOTING", "DISTRICT", "THE", "OF", "AND"}
    return {t for t in tokens if t not in drop}


def fuzzy_match_precinct_to_2024_code(
    county_norm: str,
    precinct_norm: str,
    fuzzy_candidates: Dict[str, List[Tuple[str, str]]],
) -> str:
    """Conservative fuzzy fallback for legacy labels missing direct crosswalk rows."""
    county = norm_county(county_norm)
    query = norm_precinct_name(precinct_norm)
    cands = fuzzy_candidates.get(county, [])
    if not (county and query and cands):
        return ""

    q_tokens = fuzzy_precinct_tokens(query)
    scored: List[Tuple[float, int, str, str]] = []
    for cand_norm, code in cands:
        score = SequenceMatcher(None, query, cand_norm).ratio()
        shared = len(q_tokens.intersection(fuzzy_precinct_tokens(cand_norm)))
        scored.append((float(score), int(shared), cand_norm, code))
    if not scored:
        return ""

    scored.sort(key=lambda x: (x[0], x[1], x[2]), reverse=True)
    best_score, best_shared, _best_name, best_code = scored[0]

    second_diff_score = 0.0
    for score, _shared, _name, code in scored[1:]:
        if code != best_code:
            second_diff_score = float(score)
            break

    strong_match = best_score >= 0.82 and (best_score - second_diff_score) >= 0.02
    medium_match = (
        best_score >= 0.78
        and best_shared >= 2
        and (best_score - second_diff_score) >= 0.04
    )
    if strong_match or medium_match:
        return best_code
    return ""


def legacy_precinct_override_vtd20_code(county_norm: str, precinct_norm: str) -> str:
    county = norm_county(county_norm)
    precinct = norm_precinct_name(precinct_norm)
    code = LEGACY_PRECINCT_VTD20_OVERRIDES.get((county, precinct), "")
    if code and code.isdigit():
        return code.zfill(6)
    return ""


def load_2024_prctseq_by_county() -> Dict[str, set]:
    """Return county_norm -> set(int PRCTSEQ) from 2024 CSV."""
    path = DATA_DIR / "20241105__tn__general__precinct.csv"
    out: Dict[str, set] = defaultdict(set)
    if not path.exists():
        return out
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for r in reader:
            county = norm_county(r.get("COUNTY", ""))
            seq_raw = norm_space(r.get("PRCTSEQ", ""))
            if not county or not seq_raw or not seq_raw.isdigit():
                continue
            out[county].add(int(seq_raw))
    return out


def extract_leading_precinct_code_tokens(raw: str) -> List[str]:
    """Extract normalized leading precinct code tokens, e.g. '65E' -> ['65-E', '65']."""
    s = norm_space(raw).upper()
    if not s:
        return []

    m = re.match(r"^\s*(\d{1,3})(?:\s*[- ]?\s*([A-Z]{1,2}))?\b", s)
    if not m:
        return []

    num = str(int(m.group(1)))
    suf = norm_space(m.group(2) or "")
    out: List[str] = []
    if suf:
        out.append(f"{num}-{suf}")
    out.append(num)
    return out


def load_vtd20_leading_code_map() -> Dict[Tuple[str, str], List[str]]:
    """Map (countyfp, leading code like '65-E'/'65') -> VTD20 code(s)."""
    out: Dict[Tuple[str, str], set] = defaultdict(set)
    rows: List[dict] = []
    if DRA_VTD20_CATALOG_CSV.exists():
        with DRA_VTD20_CATALOG_CSV.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            for r in reader:
                rows.append(
                    {
                        "COUNTYFP20": norm_space(str(r.get("county_fips", ""))).zfill(3),
                        "VTDST20": norm_space(str(r.get("vtd_code", ""))),
                        "NAME20": norm_space(str(r.get("vtd_name", ""))),
                    }
                )
    elif VTD20_NAME_ZIP.exists():
        gdf = gpd.read_file(VTD20_NAME_ZIP)
        rows = gdf.drop(columns="geometry", errors="ignore").to_dict("records")
    else:
        return {}

    for r in rows:
        countyfp = norm_space(str(r.get("COUNTYFP20", ""))).zfill(3)
        raw_code = norm_space(str(r.get("VTDST20", "")))
        name20 = norm_space(str(r.get("NAME20", ""))).upper()
        if not (countyfp and raw_code and name20):
            continue
        vtd_code = raw_code.zfill(6) if raw_code.isdigit() else raw_code

        m = re.match(r"^\s*(\d{1,3})(?:\s*[- ]?\s*([A-Z]{1,2}))?\s*$", name20)
        if not m:
            continue
        num = str(int(m.group(1)))
        suf = norm_space(m.group(2) or "")
        if suf:
            out[(countyfp, f"{num}-{suf}")].add(vtd_code)
        else:
            out[(countyfp, num)].add(vtd_code)

    return {
        k: sorted(v)
        for k, v in out.items()
        if v
    }


def build_2024_prctseq_to_vtd_lookup(
    county_norm_to_fp: Dict[str, str],
    vtd20_name_key_map: Dict[Tuple[str, str], List[str]],
    vtd20_leading_code_map: Dict[Tuple[str, str], List[str]],
) -> Dict[Tuple[str, int], str]:
    """Map (countyfp, PRCTSEQ int) -> VTD20 code using 2024 precinct names."""
    path = DATA_DIR / "20241105__tn__general__precinct.csv"
    out_raw: Dict[Tuple[str, int], set] = defaultdict(set)
    if not path.exists() or not vtd20_name_key_map:
        return {}

    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for r in reader:
            county_norm = norm_county(r.get("COUNTY", ""))
            county_fp = county_norm_to_fp.get(county_norm, "")
            seq_raw = norm_space(r.get("PRCTSEQ", ""))
            precinct_raw = norm_space(r.get("PRECINCT", ""))
            if not (county_fp and seq_raw and seq_raw.isdigit() and precinct_raw):
                continue
            seq_int = int(seq_raw)
            codes = set()
            for token in extract_leading_precinct_code_tokens(precinct_raw):
                for code in vtd20_leading_code_map.get((county_fp, token), []):
                    if code and code.isdigit():
                        codes.add(str(code).zfill(6))
            if len(codes) == 1:
                out_raw[(county_fp, seq_int)].update(codes)
                continue

            # Prefer high-specificity keys, but also allow plain text keys when
            # they are county-unique (candidate set collapses to a single code).
            # Avoid NUM:* keys because they are almost always ambiguous.
            allowed_prefixes = ("FULL:", "PAIR:", "TXTNUM:", "NUMTXT:", "TXT:")
            for key in extract_precinct_name_keys(precinct_raw):
                if not key.startswith(allowed_prefixes):
                    continue
                for code in vtd20_name_key_map.get((county_fp, key), []):
                    if code and code.isdigit():
                        codes.add(str(code).zfill(6))
            if len(codes) == 1:
                out_raw[(county_fp, seq_int)].update(codes)

    return {
        k: next(iter(v))
        for k, v in out_raw.items()
        if len(v) == 1
    }


def build_2024_prctseq_to_vtd_candidates(
    county_norm_to_fp: Dict[str, str],
    vtd20_name_key_map: Dict[Tuple[str, str], List[str]],
    vtd20_leading_code_map: Dict[Tuple[str, str], List[str]],
    *,
    max_candidates_per_precinct: int = 60,
) -> Dict[Tuple[str, int], List[str]]:
    """Return (countyfp, PRCTSEQ int) -> list[VTD20 code] candidates from 2024 precinct labels."""
    path = DATA_DIR / "20241105__tn__general__precinct.csv"
    out_raw: Dict[Tuple[str, int], set] = defaultdict(set)
    if not path.exists() or not vtd20_name_key_map:
        return {}

    allowed_prefixes = ("FULL:", "PAIR:", "TXTNUM:", "NUMTXT:", "TXT:", "NUM:")
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for r in reader:
            county_norm = norm_county(r.get("COUNTY", ""))
            county_fp = county_norm_to_fp.get(county_norm, "")
            seq_raw = norm_space(r.get("PRCTSEQ", ""))
            precinct_raw = norm_space(r.get("PRECINCT", ""))
            if not (county_fp and seq_raw and seq_raw.isdigit() and precinct_raw):
                continue
            seq_int = int(seq_raw)
            key = (county_fp, seq_int)
            cur = out_raw[key]
            if len(cur) >= int(max_candidates_per_precinct):
                continue

            for token in extract_leading_precinct_code_tokens(precinct_raw):
                for code in vtd20_leading_code_map.get((county_fp, token), []):
                    if code and str(code).isdigit():
                        cur.add(str(code).zfill(6))
                        if len(cur) >= int(max_candidates_per_precinct):
                            break
                if len(cur) >= int(max_candidates_per_precinct):
                    break

            if len(cur) >= int(max_candidates_per_precinct):
                continue
            for key_name in extract_precinct_name_keys(precinct_raw):
                if not key_name.startswith(allowed_prefixes):
                    continue
                for code in vtd20_name_key_map.get((county_fp, key_name), []):
                    if code and str(code).isdigit():
                        cur.add(str(code).zfill(6))
                        if len(cur) >= int(max_candidates_per_precinct):
                            break
                if len(cur) >= int(max_candidates_per_precinct):
                    break

    out: Dict[Tuple[str, int], List[str]] = {}
    for k, v in out_raw.items():
        if not v:
            continue
        out[k] = sorted(v)
    return out


def build_2024_prctseq_district_weights_raw(
    county_norm_to_fp: Dict[str, str],
    office_marker: str,
) -> Dict[Tuple[str, str], List[Tuple[str, float]]]:
    """Build (countyfp, PRCTSEQ6) -> district weights from 2024 precinct rows."""
    path = DATA_DIR / "20241105__tn__general__precinct.csv"
    if not path.exists():
        return {}

    raw: Dict[Tuple[str, str], Dict[str, float]] = defaultdict(lambda: defaultdict(float))
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for r in reader:
            county_norm = norm_county(r.get("COUNTY", ""))
            county_fp = county_norm_to_fp.get(county_norm, "")
            seq_raw = norm_space(r.get("PRCTSEQ", ""))
            office = norm_space(r.get("OFFICENAME", "")).upper()
            if not (county_fp and seq_raw and seq_raw.isdigit()):
                continue
            if office_marker not in office:
                continue

            district = parse_district(r.get("JURISID", ""), office)
            if not district:
                district = parse_district("", office)
            if not district:
                continue

            votes_total = 0.0
            for k, v in r.items():
                if str(k).upper().startswith("PVTALLY"):
                    votes_total += float(parse_votes(v))
            row_weight = votes_total if votes_total > 0 else 1.0
            raw[(county_fp, seq_raw.zfill(6))][str(district)] += row_weight

    out: Dict[Tuple[str, str], List[Tuple[str, float]]] = {}
    for key, dmap in raw.items():
        total = float(sum(v for v in dmap.values() if v > 0))
        if total <= 0:
            continue
        rows = sorted(
            ((str(d), float(v) / total) for d, v in dmap.items() if float(v) > 0),
            key=lambda x: x[1],
            reverse=True,
        )
        if rows:
            out[key] = rows
    return out


def build_2024_state_house_prctseq_district_weights_raw(
    county_norm_to_fp: Dict[str, str],
) -> Dict[Tuple[str, str], List[Tuple[str, float]]]:
    """Build (countyfp, PRCTSEQ6) -> state-house district weights from 2024 precinct rows."""
    return build_2024_prctseq_district_weights_raw(
        county_norm_to_fp=county_norm_to_fp,
        office_marker="TENNESSEE HOUSE OF REPRESENTATIVES DISTRICT",
    )


def build_2024_state_senate_prctseq_district_weights_raw(
    county_norm_to_fp: Dict[str, str],
) -> Dict[Tuple[str, str], List[Tuple[str, float]]]:
    """Build (countyfp, PRCTSEQ6) -> state-senate district weights from 2024 precinct rows."""
    return build_2024_prctseq_district_weights_raw(
        county_norm_to_fp=county_norm_to_fp,
        office_marker="TENNESSEE SENATE DISTRICT",
    )


def build_state_house_to_state_senate_weights() -> Dict[str, List[Tuple[str, float]]]:
    """Build state-house -> state-senate weights by polygon area overlap."""
    if not (STATE_HOUSE_DISTRICT_GEOJSON.exists() and STATE_SENATE_DISTRICT_GEOJSON.exists()):
        return {}

    house = gpd.read_file(STATE_HOUSE_DISTRICT_GEOJSON)[["SLDLST", "geometry"]].copy()
    senate = gpd.read_file(STATE_SENATE_DISTRICT_GEOJSON)[["SLDUST", "geometry"]].copy()

    house["HOUSE"] = house["SLDLST"].apply(normalize_district_code)
    senate["SENATE"] = senate["SLDUST"].apply(normalize_district_code)

    house = house[(house["HOUSE"] != "") & house["geometry"].notna()].copy()
    senate = senate[(senate["SENATE"] != "") & senate["geometry"].notna()].copy()
    if house.empty or senate.empty:
        return {}

    house = house.to_crs(5070)
    senate = senate.to_crs(5070)

    inter = gpd.overlay(
        house[["HOUSE", "geometry"]],
        senate[["SENATE", "geometry"]],
        how="intersection",
        keep_geom_type=False,
    )
    if inter.empty:
        return {}

    inter["area"] = inter.geometry.area
    inter = inter[inter["area"] > 0].copy()
    if inter.empty:
        return {}

    grouped = inter.groupby(["HOUSE", "SENATE"], as_index=False)["area"].sum()
    out: Dict[str, List[Tuple[str, float]]] = {}
    for house_dist, frame in grouped.groupby("HOUSE"):
        total = float(frame["area"].sum())
        if total <= 0:
            continue
        rows = sorted(
            (
                (str(sen), float(area) / total)
                for sen, area in zip(frame["SENATE"], frame["area"])
                if float(area) > 0
            ),
            key=lambda x: x[1],
            reverse=True,
        )
        if rows:
            out[str(house_dist)] = rows
    return out


def load_prctseq_to_vtd20_overrides() -> Dict[Tuple[str, int], str]:
    """Load optional manual overrides for PRCTSEQ -> VTD20 codes.

    Expected CSV columns:
      - county_fp (3-digit)
      - prctseq (numeric, 1-6 digits)
      - vtd20 (6-digit numeric)
    """
    path = PRCTSEQ_TO_VTD20_OVERRIDES_CSV
    if not path.exists():
        return {}
    out: Dict[Tuple[str, int], str] = {}
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for r in reader:
            county_fp = norm_space(r.get("county_fp", "")).zfill(3)
            prctseq_raw = norm_space(r.get("prctseq", ""))
            vtd_raw = norm_space(r.get("vtd20", ""))
            if not (county_fp and prctseq_raw and prctseq_raw.isdigit() and vtd_raw and vtd_raw.isdigit()):
                continue
            out[(county_fp, int(prctseq_raw))] = str(int(vtd_raw)).zfill(6)
    return out


def derive_state_senate_prctseq_weights_from_state_house(
    state_house_prctseq_weights: Dict[Tuple[str, str], List[Tuple[str, float]]],
    house_to_senate_weights: Dict[str, List[Tuple[str, float]]],
) -> Dict[Tuple[str, str], List[Tuple[str, float]]]:
    """Derive (countyfp, PRCTSEQ6) -> state-senate weights from state-house weights."""
    if not state_house_prctseq_weights or not house_to_senate_weights:
        return {}

    raw: Dict[Tuple[str, str], Dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for key, house_allocs in state_house_prctseq_weights.items():
        for house_dist, w_house in house_allocs:
            w_house_f = float(w_house)
            if w_house_f <= 0:
                continue
            for senate_dist, w_map in house_to_senate_weights.get(str(house_dist), []):
                w = w_house_f * float(w_map)
                if w <= 0:
                    continue
                raw[key][str(senate_dist)] += w

    out: Dict[Tuple[str, str], List[Tuple[str, float]]] = {}
    for key, dmap in raw.items():
        total = float(sum(v for v in dmap.values() if v > 0))
        if total <= 0:
            continue
        rows = sorted(
            ((str(d), float(v) / total) for d, v in dmap.items() if float(v) > 0),
            key=lambda x: x[1],
            reverse=True,
        )
        if rows:
            out[key] = rows
    return out


def build_2024_prctseq_district_weights_to_vtd(
    prctseq_weights: Dict[Tuple[str, str], List[Tuple[str, float]]],
    offsets_by_county: Dict[str, List[int]],
    vtd_ints_by_county: Dict[str, set],
    prctseq_exact_to_vtd: Dict[Tuple[str, int], str],
) -> Dict[Tuple[str, str], List[Tuple[str, float]]]:
    """Convert (countyfp, PRCTSEQ6) district weights into (countyfp, VTD20) weights."""
    raw: Dict[Tuple[str, str], Dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for (county_fp, seq_code), rows in prctseq_weights.items():
        if not seq_code or not seq_code.isdigit():
            continue
        vtd_code = prctseq_to_vtd(
            county_fp=county_fp,
            seq_code6=seq_code,
            offsets_by_county=offsets_by_county,
            vtd_ints_by_county=vtd_ints_by_county,
            prctseq_exact_to_vtd=prctseq_exact_to_vtd,
        )
        if not vtd_code or not vtd_code.isdigit():
            continue
        for district, weight in rows:
            w = float(weight)
            if w <= 0:
                continue
            raw[(county_fp, vtd_code.zfill(6))][str(district)] += w

    out: Dict[Tuple[str, str], List[Tuple[str, float]]] = {}
    for key, dmap in raw.items():
        total = float(sum(v for v in dmap.values() if v > 0))
        if total <= 0:
            continue
        rows = sorted(
            ((str(d), float(v) / total) for d, v in dmap.items() if float(v) > 0),
            key=lambda x: x[1],
            reverse=True,
        )
        if rows:
            out[key] = rows
    return out


def normalize_district_code(raw) -> str:
    s = norm_space(str(raw or ""))
    if not s:
        return ""
    m = re.search(r"(\d+)", s)
    if m:
        return str(int(m.group(1)))
    return s


def load_legislative_split_overrides() -> Dict[str, Dict[Tuple[str, str], List[Tuple[str, float]]]]:
    """Load block/CVAP-weighted precinct splits for the enacted 2022 legislative lines."""
    raw: Dict[str, Dict[Tuple[str, str], Dict[str, float]]] = defaultdict(
        lambda: defaultdict(lambda: defaultdict(float))
    )
    if not DISTRICT_SPLIT_OVERRIDES_CSV.exists():
        return {}
    county_norm_to_fp, _ = load_county_maps()
    with DISTRICT_SPLIT_OVERRIDES_CSV.open("r", encoding="utf-8-sig", newline="") as source:
        for row in csv.DictReader(source):
            scope = norm_space(row.get("scope", ""))
            if scope not in {"state_house", "state_senate"} or norm_space(row.get("lines_year", "")) != "2022":
                continue
            countyfp = county_norm_to_fp.get(norm_county(row.get("county_norm", "")), "")
            precinct = norm_space(row.get("prec_id", "")).zfill(6)
            district = normalize_district_code(row.get("district_num", ""))
            try:
                weight = float(row.get("area_weight", 0) or 0)
            except ValueError:
                continue
            if countyfp and precinct and district and weight > 0:
                raw[scope][(countyfp, precinct)][district] += weight
    out = {}
    for scope, mappings in raw.items():
        out[scope] = {}
        for key, dmap in mappings.items():
            total = sum(dmap.values())
            if total > 0:
                out[scope][key] = sorted(
                    ((district, weight / total) for district, weight in dmap.items()),
                    key=lambda item: item[1], reverse=True,
                )
    return out


def build_district_weight_maps_from_overlay() -> Tuple[
    Dict[str, Dict[Tuple[str, str], List[Tuple[str, float]]]],
    Dict[str, Dict[str, List[Tuple[str, float]]]],
]:
    """Build district weights by area overlap between precinct polygons and district polygons."""
    if not PRECINCT_OVERLAY_GEOJSON.exists():
        raise FileNotFoundError("Missing Data/tn_voting_precincts.geojson")

    scope_shapes = {
        "congressional": (CONGRESSIONAL_DISTRICT_GEOJSON, "CD118FP"),
        "state_house": (STATE_HOUSE_DISTRICT_GEOJSON, "SLDLST"),
        "state_senate": (STATE_SENATE_DISTRICT_GEOJSON, "SLDUST"),
    }
    for shp, _field in scope_shapes.values():
        if not shp.exists():
            raise FileNotFoundError(f"Missing {shp}")

    county_norm_to_fp, _ = load_county_maps()
    vtd = gpd.read_file(PRECINCT_OVERLAY_GEOJSON)[["county_norm", "prec_id", "geometry"]].copy()
    vtd["COUNTYFP"] = vtd["county_norm"].apply(
        lambda c: county_norm_to_fp.get(norm_county(str(c)), "")
    )
    vtd["VTD"] = vtd["prec_id"].astype(str).str.zfill(6)
    vtd = vtd[(vtd["COUNTYFP"] != "") & (vtd["VTD"] != "")].copy()
    vtd = vtd[vtd["geometry"].notna()].copy()
    vtd = vtd.to_crs(5070)
    counties = gpd.read_file(COUNTY_GEOJSON)[["COUNTYFP20", "geometry"]].copy()
    counties["COUNTYFP"] = counties["COUNTYFP20"].astype(str).str.zfill(3)
    counties = counties[counties["geometry"].notna()].to_crs(5070)
    county_geometry = dict(zip(counties["COUNTYFP"], counties.geometry))
    # A few source precinct polygons extend microscopically across their labelled
    # county boundary.  Clip first so those contacts cannot leak votes to a
    # neighboring county's House district.
    vtd["geometry"] = [
        geom.intersection(county_geometry[countyfp])
        if countyfp in county_geometry else geom
        for countyfp, geom in zip(vtd["COUNTYFP"], vtd.geometry)
    ]
    vtd["vtd_area"] = vtd.geometry.area
    vtd = vtd[vtd["vtd_area"] > 0].copy()

    precinct_out: Dict[str, Dict[Tuple[str, str], List[Tuple[str, float]]]] = {}
    county_out: Dict[str, Dict[str, List[Tuple[str, float]]]] = {}
    split_overrides = load_legislative_split_overrides()

    for scope, (shape_path, district_field) in scope_shapes.items():
        districts = gpd.read_file(shape_path)[[district_field, "geometry"]].copy()
        districts["DISTRICT"] = districts[district_field].apply(normalize_district_code)
        districts = districts[(districts["DISTRICT"] != "") & districts["geometry"].notna()].copy()
        districts = districts.to_crs(5070)

        left = vtd[["COUNTYFP", "VTD", "vtd_area", "geometry"]].copy()
        right = districts[["DISTRICT", "geometry"]].copy()
        intersections = gpd.overlay(left, right, how="intersection", keep_geom_type=False)
        if intersections.empty:
            precinct_out[scope] = {}
            county_out[scope] = {}
            continue

        intersections["inter_area"] = intersections.geometry.area
        intersections = intersections[intersections["inter_area"] > 0].copy()
        intersections["weight"] = intersections["inter_area"] / intersections["vtd_area"]

        grouped = (
            intersections.groupby(["COUNTYFP", "VTD", "DISTRICT"], as_index=False)["weight"]
            .sum()
        )
        mapping: Dict[Tuple[str, str], List[Tuple[str, float]]] = defaultdict(list)
        for (countyfp, vtd_code), frame in grouped.groupby(["COUNTYFP", "VTD"]):
            total = float(frame["weight"].sum())
            if total <= 0:
                continue
            rows = sorted(
                (
                    (str(d), float(w) / total)
                    for d, w in zip(frame["DISTRICT"], frame["weight"])
                    if float(w) > 0
                ),
                key=lambda x: x[1],
                reverse=True,
            )
            if scope in {"state_house", "state_senate"} and rows:
                if rows[0][1] >= LEGISLATIVE_COUNTY_CLUSTER_THRESHOLD:
                    rows = [(rows[0][0], 1.0)]
                else:
                    rows = [row for row in rows if row[1] > LEGISLATIVE_COUNTY_SLIVER_THRESHOLD]
                    row_total = sum(weight for _district, weight in rows)
                    rows = [(district, weight / row_total) for district, weight in rows] if row_total else []
            if rows:
                mapping[(str(countyfp).zfill(3), str(vtd_code).zfill(6))] = rows
        precinct_out[scope] = dict(mapping)

        # County fallback weights come from official county polygons, independently
        # of precinct coverage.  This is also where the NC county-cluster rule is
        # applied for state House.
        county_inter = gpd.overlay(
            counties[["COUNTYFP", "geometry"]],
            districts[["DISTRICT", "geometry"]],
            how="intersection",
            keep_geom_type=False,
        )
        county_inter["inter_area"] = county_inter.geometry.area
        county_totals = counties[["COUNTYFP", "geometry"]].copy()
        county_totals["county_area"] = county_totals.geometry.area
        county_inter = county_inter.merge(
            county_totals[["COUNTYFP", "county_area"]], on="COUNTYFP", how="left"
        )
        county_inter["weight"] = county_inter["inter_area"] / county_inter["county_area"]

        county_mapping: Dict[str, List[Tuple[str, float]]] = defaultdict(list)
        for countyfp, frame in county_inter.groupby("COUNTYFP"):
            raw_rows = sorted(
                (
                    (str(d), float(w))
                    for d, w in zip(frame["DISTRICT"], frame["weight"])
                    if float(w) > 0
                ),
                key=lambda x: x[1],
                reverse=True,
            )
            if scope in {"state_house", "state_senate"} and raw_rows:
                if raw_rows[0][1] >= LEGISLATIVE_COUNTY_CLUSTER_THRESHOLD:
                    raw_rows = [(raw_rows[0][0], 1.0)]
                else:
                    raw_rows = [
                        row for row in raw_rows
                        if row[1] > LEGISLATIVE_COUNTY_SLIVER_THRESHOLD
                    ]
            total = sum(weight for _district, weight in raw_rows)
            rows = [(district, weight / total) for district, weight in raw_rows] if total > 0 else []
            if rows:
                county_mapping[str(countyfp).zfill(3)] = rows
        county_out[scope] = dict(county_mapping)

        if scope in {"state_house", "state_senate"}:
            allowed_by_county = {
                countyfp: {district for district, _weight in rows}
                for countyfp, rows in county_mapping.items()
            }
            cleaned_mapping = {}
            for key, rows in precinct_out[scope].items():
                allowed = allowed_by_county.get(key[0], set())
                kept = [(district, weight) for district, weight in rows if district in allowed]
                total = sum(weight for _district, weight in kept)
                if total > 0:
                    cleaned_mapping[key] = [
                        (district, weight / total) for district, weight in kept
                    ]
            precinct_out[scope] = cleaned_mapping
            # NC-style preference order: official block/VAP split weights supersede
            # polygon area for known split precincts.
            precinct_out[scope].update(split_overrides.get(scope, {}))

    return precinct_out, county_out


def build_district_weight_maps() -> Tuple[
    Dict[str, Dict[Tuple[str, str], List[Tuple[str, float]]]],
    Dict[str, Dict[str, List[Tuple[str, float]]]],
]:
    """Build district weights by precinct-polygon to district-polygon area overlap only."""
    if gpd is None:
        return {}, {}
    required = [
        PRECINCT_OVERLAY_GEOJSON,
        CONGRESSIONAL_DISTRICT_GEOJSON,
        STATE_HOUSE_DISTRICT_GEOJSON,
        STATE_SENATE_DISTRICT_GEOJSON,
    ]
    missing = [str(p) for p in required if not p.exists()]
    if missing:
        raise FileNotFoundError(
            "Missing required overlay inputs for district weight join: " + ", ".join(missing)
        )
    return build_district_weight_maps_from_overlay()


def load_vtd_overlap_to_2020_map(
    path: Path,
    src_code_width: int,
    min_src_weight: float = OVERLAP_MIN_SRC_WEIGHT,
) -> Dict[Tuple[str, str], List[Tuple[str, float]]]:
    """Load src-year VTD -> 2020 VTD overlap weights.

    Expected CSV columns from scripts/build_tn_vtd_overlap_crosswalks.py:
      - src_countyfp, src_vtdst, dst_vtdst, src_weight
    """
    out: Dict[Tuple[str, str], List[Tuple[str, float]]] = {}
    if not path.exists():
        return out

    raw: Dict[Tuple[str, str], Dict[str, float]] = defaultdict(lambda: defaultdict(float))
    with path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for r in reader:
            countyfp = norm_space(r.get("src_countyfp", "")).zfill(3)
            src_code = norm_space(r.get("src_vtdst", ""))
            dst_code = norm_space(r.get("dst_vtdst", ""))
            try:
                src_weight = float(r.get("src_weight", "") or 0.0)
            except ValueError:
                src_weight = 0.0

            if not countyfp or not src_code or not dst_code or src_weight <= 0:
                continue
            if src_code.isdigit():
                src_code = src_code.zfill(src_code_width)
            if dst_code.isdigit():
                dst_code = dst_code.zfill(6)
            raw[(countyfp, src_code)][dst_code] += src_weight

    for key, dst_map in raw.items():
        if not dst_map:
            continue
        filtered = {d: w for d, w in dst_map.items() if w >= min_src_weight}
        if not filtered:
            # Keep dominant destination if everything is tiny slivers.
            dmax = max(dst_map.keys(), key=lambda d: dst_map[d])
            filtered = {dmax: dst_map[dmax]}
        total = sum(filtered.values())
        if total <= 0:
            continue
        out[key] = sorted(
            ((d, w / total) for d, w in filtered.items() if w > 0),
            key=lambda x: x[1],
            reverse=True,
        )
    return out


def overlap_source_year_for_election(year: int) -> Optional[int]:
    y = int(year)
    if y <= 2008:
        return 2000
    if 2009 <= y <= 2018:
        return 2010
    return None


def overlap_source_year_candidates(year: int) -> List[int]:
    """Preferred source-year lookup order for overlap remapping."""
    y = int(year)
    if y <= 2008:
        return [2000, 2010]
    if 2009 <= y <= 2018:
        return [2010, 2000]
    # 2020+ rows can still include legacy precinct labels that map via 2010/2000 VTDs.
    return [2010, 2000]


def source_code_candidates_for_overlap(code_numeric: str, src_year: int) -> List[str]:
    """Return ordered candidate source VTD codes for overlap lookup."""
    code = norm_space(code_numeric)
    if not code or not code.isdigit():
        return []
    candidates: List[str] = []

    def add(v: str) -> None:
        if v and v not in candidates:
            candidates.append(v)

    # Preserve raw representation first.
    add(code)
    # Add integer-normalized forms to handle 0001 vs 000001 mismatches.
    n = str(int(code))
    if src_year in {2000, 2010}:
        add(n.zfill(4))
        add(code[-4:].zfill(4))
    add(n.zfill(6))
    return candidates


def _precinct_text_variants(raw: str) -> List[str]:
    s = norm_text(raw)
    if not s:
        return []
    raw_words = [w for w in re.findall(r"[A-Z]+", s) if len(w) >= 2 and w not in {"OF", "THE", "AND"}]
    stop = {
        "SCHOOL",
        "ELEMENTARY",
        "MIDDLE",
        "HIGH",
        "CHURCH",
        "CENTER",
        "CENTRE",
        "COMMUNITY",
        "HALL",
        "FIRE",
        "STATION",
        "BAPTIST",
        "METHODIST",
        "PRESBYTERIAN",
        "CATHOLIC",
        "UNITED",
        "COUNTY",
        "CITY",
        "PRECINCT",
        "VOTE",
        "VOTING",
        "WARD",
        "DISTRICT",
        "LIBRARY",
        "ANNEX",
        "CLUB",
        "HOUSE",
        "BOARD",
        "EDUCATION",
        "CHAPEL",
        "PARK",
        "CHRIST",
        "OF",
        "THE",
        "AND",
    }
    variants: List[str] = []

    def add(v: str) -> None:
        if v and v not in variants:
            variants.append(v)

    def add_word_variants(words: List[str]) -> None:
        if not words:
            return
        add(" ".join(words))
        add(" ".join(w[:4] for w in words if w))
        add(" ".join(w[:2] for w in words if w))
        add(words[0])
        if len(words) >= 2:
            add(" ".join(words[:2]))

    def expand_compound_words(words: List[str]) -> List[str]:
        if not words:
            return []
        suffixes = (
            "VIEW",
            "CREEK",
            "CENTER",
            "SCHOOL",
            "HALL",
            "PARK",
            "CHURCH",
            "STATION",
            "COUNTY",
            "CITY",
        )
        out: List[str] = []
        for w in words:
            split_done = False
            for suf in suffixes:
                if len(w) > len(suf) + 2 and w.endswith(suf):
                    out.append(w[: -len(suf)])
                    out.append(suf)
                    split_done = True
                    break
            if not split_done:
                out.append(w)
        return out

    # Keep raw phrase variants so names composed of location words (e.g. CITY PARK)
    # can still match, while also adding filtered variants for robustness.
    add_word_variants(raw_words)
    add_word_variants(expand_compound_words(raw_words))
    filtered_words = [w for w in raw_words if w not in stop]
    add_word_variants(filtered_words)
    add_word_variants(expand_compound_words(filtered_words))
    return [v for v in variants if v]


def extract_precinct_name_keys(raw: str) -> List[str]:
    """Build robust precinct matching keys across split and name-based patterns."""
    s = norm_text(raw)
    if not s:
        return []
    nums = [int(n) for n in re.findall(r"\d+", s)]
    text_variants = _precinct_text_variants(s)
    keys: List[str] = []

    def add(k: str) -> None:
        if k and k not in keys:
            keys.append(k)

    # Preserve exact normalized label for high-confidence lookups.
    add(f"FULL:{s}")
    if len(nums) >= 2:
        add(f"PAIR:{nums[0]:02d}:{nums[1]:02d}")
        add(f"PAIR:{nums[0]:02d}:{nums[-1]:02d}")
    if nums:
        add(f"NUM:{nums[0]:02d}")
        add(f"NUM:{nums[-1]:02d}")
    if nums and text_variants:
        for tv in text_variants:
            add(f"TXTNUM:{tv}:{nums[0]:02d}")
            add(f"NUMTXT:{nums[0]:02d}:{tv}")
            add(f"TXTNUM:{tv}:{nums[-1]:02d}")
            add(f"NUMTXT:{nums[-1]:02d}:{tv}")
    for tv in text_variants:
        add(f"TXT:{tv}")
    return keys


def _expand_compass_abbrev_tokens(raw: str) -> str:
    s = norm_space(raw)
    if not s:
        return ""
    for short, full in (("N", "NORTH"), ("S", "SOUTH"), ("E", "EAST"), ("W", "WEST")):
        s = re.sub(rf"\b{short}\b", full, s)
    return norm_text(s)


def source_label_variants_for_overlap(code_label: str) -> List[str]:
    """Generate normalized label variants for historical VTD name matching."""
    s = norm_space(code_label).upper()
    if not s:
        return []
    if s.startswith("UNM-"):
        s = s[4:]
    elif s.startswith("NG-"):
        s = s[3:]
    s = s.replace("_", " ")

    variants: List[str] = []

    def add(v: str) -> None:
        nv = norm_text(v)
        if nv and nv not in variants:
            variants.append(nv)

    raw_forms = [s]
    lead_trim = re.sub(r"^\d+\s+", "", s).strip()
    if lead_trim and lead_trim != s:
        raw_forms.append(lead_trim)

    for raw in raw_forms:
        add(raw)
        add(_expand_compass_abbrev_tokens(raw))

        trimmed = re.sub(r"\b\d+\b\s*$", "", raw).strip()
        if trimmed and trimmed != raw:
            add(trimmed)
            add(_expand_compass_abbrev_tokens(trimmed))

        leadless = re.sub(r"^\d+\s+", "", raw).strip()
        if leadless and leadless != raw:
            add(leadless)
            add(_expand_compass_abbrev_tokens(leadless))

            leadless_trimmed = re.sub(r"\b\d+\b\s*$", "", leadless).strip()
            if leadless_trimmed and leadless_trimmed != leadless:
                add(leadless_trimmed)
                add(_expand_compass_abbrev_tokens(leadless_trimmed))

    return variants


def source_name_keys_for_overlap(code_label: str) -> List[str]:
    """Return parsed precinct matching keys from non-numeric UNM/NG labels."""
    out: List[str] = []

    def add(k: str) -> None:
        if k and k not in out:
            out.append(k)

    for label_variant in source_label_variants_for_overlap(code_label):
        for key in extract_precinct_name_keys(label_variant):
            add(key)
    return out


def is_strong_crosswalk_split_key(key: str) -> bool:
    """Restrict crosswalk split-join keys to high-specificity forms."""
    if not key:
        return False
    return key.startswith("PAIR:") or key.startswith("TXTNUM:") or key.startswith("NUMTXT:")


def _add_vtd_name_key_rows(
    rows: Iterable[dict],
    county_col: str,
    code_col: str,
    name_cols: List[str],
    code_width: int,
    out: Dict[Tuple[str, str], set],
) -> None:
    for r in rows:
        countyfp = norm_space(str(r.get(county_col, ""))).zfill(3)
        raw_code = norm_space(str(r.get(code_col, "")))
        if not countyfp or not raw_code:
            continue
        src_code = raw_code.zfill(code_width) if raw_code.isdigit() else raw_code
        for col in name_cols:
            for key in extract_precinct_name_keys(r.get(col, "")):
                out[(countyfp, key)].add(src_code)


def load_vtd_name_key_map(src_year: int) -> Dict[Tuple[str, str], List[str]]:
    """Map (countyfp, split_key like '01 3') -> source VTD codes for a source year."""
    out: Dict[Tuple[str, str], set] = defaultdict(set)

    if src_year == 2010:
        if not VTD10_SHAPEFILE_ZIP.exists():
            return {}
        gdf = gpd.read_file(VTD10_SHAPEFILE_ZIP)
        rows = gdf.drop(columns="geometry", errors="ignore").to_dict("records")
        _add_vtd_name_key_rows(
            rows=rows,
            county_col="COUNTYFP10",
            code_col="VTDST10",
            name_cols=["NAME10", "NAMELSAD10"],
            code_width=4,
            out=out,
        )
    elif src_year == 2000:
        if not VTD00_COUNTY_ZIP_DIR.exists():
            return {}
        for zip_path in sorted(VTD00_COUNTY_ZIP_DIR.glob("tl_2008_*_vtd00.zip")):
            gdf = gpd.read_file(zip_path)
            rows = gdf.drop(columns="geometry", errors="ignore").to_dict("records")
            _add_vtd_name_key_rows(
                rows=rows,
                county_col="COUNTYFP00",
                code_col="VTDST00",
                name_cols=["NAME00", "NAMELSAD00"],
                code_width=4,
                out=out,
            )
    else:
        return {}

    return {
        k: sorted(v)
        for k, v in out.items()
        if v
    }


def load_vtd20_name_key_map() -> Dict[Tuple[str, str], List[str]]:
    """Map (countyfp, split_key like '01 3') -> VTD20 code(s)."""
    out: Dict[Tuple[str, str], set] = defaultdict(set)
    rows: List[dict] = []
    if DRA_VTD20_CATALOG_CSV.exists():
        with DRA_VTD20_CATALOG_CSV.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            for r in reader:
                rows.append(
                    {
                        "COUNTYFP20": norm_space(str(r.get("county_fips", ""))).zfill(3),
                        "VTDST20": norm_space(str(r.get("vtd_code", ""))),
                        "NAME20": norm_space(str(r.get("vtd_name", ""))),
                        "NAMELSAD20": norm_space(str(r.get("vtd_name", ""))),
                    }
                )
    elif VTD20_NAME_ZIP.exists():
        gdf = gpd.read_file(VTD20_NAME_ZIP)
        rows = gdf.drop(columns="geometry", errors="ignore").to_dict("records")
    else:
        return {}

    _add_vtd_name_key_rows(
        rows=rows,
        county_col="COUNTYFP20",
        code_col="VTDST20",
        name_cols=["NAME20", "NAMELSAD20"],
        code_width=6,
        out=out,
    )
    return {
        k: sorted(v)
        for k, v in out.items()
        if v
    }


def max_name_key_candidates_for_overlap(key: str) -> int:
    """Cap ambiguous name-key candidate fanout by key specificity."""
    if key.startswith("FULL:"):
        return 64
    if key.startswith("PAIR:") or key.startswith("TXTNUM:") or key.startswith("NUMTXT:"):
        return 24
    return 8


def resolve_source_codes_for_overlap(
    year: int,
    county_fp: str,
    code_numeric: str,
    code_label: str,
    overlap_maps_by_src_year: Dict[int, Dict[Tuple[str, str], List[Tuple[str, float]]]],
    vtd_name_key_maps_by_src_year: Dict[int, Dict[Tuple[str, str], List[str]]],
) -> Tuple[Optional[int], List[str]]:
    """Resolve source-era VTD codes that exist in overlap maps for a precinct label."""
    tried_any = False
    for src_year in overlap_source_year_candidates(year):
        overlap_map = overlap_maps_by_src_year.get(src_year, {})
        if not overlap_map:
            continue
        tried_any = True

        source_codes: List[str] = []
        seen_codes = set()
        for c in source_code_candidates_for_overlap(code_numeric, src_year):
            if c in seen_codes:
                continue
            if overlap_map.get((county_fp, c)):
                seen_codes.add(c)
                source_codes.append(c)

        if not source_codes:
            name_map = vtd_name_key_maps_by_src_year.get(src_year, {})
            for key in source_name_keys_for_overlap(code_label):
                candidates = name_map.get((county_fp, key), [])
                if len(candidates) > max_name_key_candidates_for_overlap(key):
                    continue
                for c in candidates:
                    if c in seen_codes:
                        continue
                    if overlap_map.get((county_fp, c)):
                        seen_codes.add(c)
                        source_codes.append(c)

        if source_codes:
            return src_year, source_codes

    if tried_any:
        return overlap_source_year_candidates(year)[0], []
    return None, []


def resolve_precinct_to_2020_code_from_overlap(
    year: int,
    county_fp: str,
    code_numeric: str,
    code_label: str,
    overlap_maps_by_src_year: Dict[int, Dict[Tuple[str, str], List[Tuple[str, float]]]],
    vtd_name_key_maps_by_src_year: Dict[int, Dict[Tuple[str, str], List[str]]],
) -> str:
    """Resolve a single best 2020 VTD code from overlap weights."""
    src_year, source_codes = resolve_source_codes_for_overlap(
        year=year,
        county_fp=county_fp,
        code_numeric=code_numeric,
        code_label=code_label,
        overlap_maps_by_src_year=overlap_maps_by_src_year,
        vtd_name_key_maps_by_src_year=vtd_name_key_maps_by_src_year,
    )
    if src_year is None or not source_codes:
        return ""

    overlap_map = overlap_maps_by_src_year.get(src_year, {})
    dst_accum: Dict[str, float] = defaultdict(float)
    source_weight = 1.0 / float(len(source_codes))
    for src_code in source_codes:
        src_to_2020 = overlap_map.get((county_fp, src_code), [])
        for dst_vtd20, src_w in src_to_2020:
            dst_accum[str(dst_vtd20).zfill(6)] += source_weight * float(src_w)
    if not dst_accum:
        return ""
    return max(sorted(dst_accum.keys()), key=lambda d: dst_accum[d])


def remap_precinct_code_to_2020_vtd_allocations(
    year: int,
    county_fp: str,
    code_numeric: str,
    code_label: str,
    scope_precinct_weights: Dict[Tuple[str, str], List[Tuple[str, float]]],
    overlap_maps_by_src_year: Dict[int, Dict[Tuple[str, str], List[Tuple[str, float]]]],
    vtd_name_key_maps_by_src_year: Dict[int, Dict[Tuple[str, str], List[str]]],
) -> List[Tuple[str, float]]:
    """Return district allocations via historical VTD overlap as fallback."""
    src_year, source_codes = resolve_source_codes_for_overlap(
        year=year,
        county_fp=county_fp,
        code_numeric=code_numeric,
        code_label=code_label,
        overlap_maps_by_src_year=overlap_maps_by_src_year,
        vtd_name_key_maps_by_src_year=vtd_name_key_maps_by_src_year,
    )
    if src_year is None or not source_codes:
        return []
    overlap_map = overlap_maps_by_src_year.get(src_year, {})

    district_accum: Dict[str, float] = defaultdict(float)
    source_weight = 1.0 / float(len(source_codes))
    for src_code in source_codes:
        src_to_2020 = overlap_map.get((county_fp, src_code), [])
        for dst_vtd20, src_w in src_to_2020:
            district_weights = scope_precinct_weights.get((county_fp, str(dst_vtd20).zfill(6)), [])
            for district, dw in district_weights:
                district_accum[district] += source_weight * float(src_w) * float(dw)

    total = sum(district_accum.values())
    if total <= 0:
        return []
    return sorted(
        ((d, w / total) for d, w in district_accum.items() if w > 0),
        key=lambda x: x[1],
        reverse=True,
    )


def build_prctseq_offsets(
    county_norm_to_fp: Dict[str, str],
    district_weights: Dict[str, Dict[Tuple[str, str], List[Tuple[str, float]]]],
    prctseq_exact_to_vtd: Dict[Tuple[str, int], str],
) -> Tuple[Dict[str, List[int]], Dict[str, set], Dict[str, List[int]]]:
    """Infer county-specific offset to map 2024 PRCTSEQ -> VTD20 code.

    Returns:
      offsets_by_county: county_fp -> ordered list[int] additive offsets
      vtd_ints_by_county: county_fp -> set(int vtd_code)
      offset_candidates_by_county: county_fp -> high-score offsets for matching
    """
    prctseq_by_county = load_2024_prctseq_by_county()
    vtd_keys = district_weights.get("congressional", {})
    vtd_ints_by_county: Dict[str, set] = defaultdict(set)
    for county_fp, vtd_code in vtd_keys.keys():
        if vtd_code.isdigit():
            vtd_ints_by_county[county_fp].add(int(vtd_code))

    offsets_by_county: Dict[str, List[int]] = {}
    offset_candidates_by_county: Dict[str, List[int]] = {}
    for county_norm, pset in prctseq_by_county.items():
        county_fp = county_norm_to_fp.get(county_norm, "")
        if not county_fp:
            continue
        vset = vtd_ints_by_county.get(county_fp, set())
        if not vset or not pset:
            continue

        # Score offsets by direct set intersection hits: for each candidate k,
        # count how many PRCTSEQ values map to an existing VTD20 code.
        #
        # This avoids a biased full cross-product diff count (which over-favors
        # mid-range offsets for contiguous sequences).
        pmin = min(pset)
        pmax = max(pset)
        vmin = min(vset)
        vmax = max(vset)
        k_min = max(-100, vmin - pmax)
        k_max = min(10000, vmax - pmin)

        # Bonus offsets implied by exact name-key matches (when available).
        exact_offset_bonus = Counter()
        for p in pset:
            exact = prctseq_exact_to_vtd.get((county_fp, int(p)), "")
            if exact and str(exact).isdigit():
                diff = int(str(exact)) - int(p)
                if -100 <= diff <= 10000:
                    exact_offset_bonus[int(diff)] += 1

        scored: List[Tuple[int, float, int]] = []
        for k in range(int(k_min), int(k_max) + 1):
            hits = 0
            weight = 0.0
            for p in pset:
                if (p + k) in vset:
                    hits += 1
                    # Tie-break toward offsets that map smaller PRCTSEQ values.
                    weight += 1.0 / (1.0 + float(p))
            if hits <= 0:
                continue
            bonus = int(exact_offset_bonus.get(int(k), 0))
            if bonus:
                hits += min(25, bonus)
                weight += 0.5 * float(min(50, bonus))
            scored.append((int(hits), float(weight), int(k)))

        scored.sort(key=lambda x: (x[0], x[1], x[2]), reverse=True)
        offset_candidates = [int(k) for _hits, _weight, k in scored[:250]]
        unmatched = set(pset)
        ranked: List[int] = []
        for _hits, _weight, k in scored[:400]:
            hit = {p for p in unmatched if (p + int(k)) in vset}
            if not hit:
                continue
            ranked.append(int(k))
            unmatched -= hit
            if len(ranked) >= 8 or not unmatched:
                break
        if ranked:
            offsets_by_county[county_fp] = ranked
        if offset_candidates:
            offset_candidates_by_county[county_fp] = offset_candidates
    return offsets_by_county, vtd_ints_by_county, offset_candidates_by_county


def build_prctseq_unique_to_vtd_map(
    county_norm_to_fp: Dict[str, str],
    vtd_ints_by_county: Dict[str, set],
    offset_candidates_by_county: Dict[str, List[int]],
    prctseq_exact_to_vtd: Dict[Tuple[str, int], str],
    prctseq_name_candidates: Dict[Tuple[str, int], List[str]],
    *,
    max_offsets: int = 120,
) -> Dict[Tuple[str, int], str]:
    """Assign 2024 PRCTSEQ -> VTD20 codes with unique (injective) matches per county.

    The PRCTSEQ IDs in 2024 exports are often a compact 1..N sequence per county,
    while VTD20 codes are larger and can have gaps. A pure "first offset that lands
    in VTD set" approach can map multiple PRCTSEQ values onto the same VTD code.
    This routine builds a county-local bipartite matching using the highest scoring
    offset candidates and any exact name-key matches, producing a stable one-to-one
    mapping where possible.
    """

    def hopcroft_karp(adj: Dict[int, List[int]]) -> Dict[int, int]:
        from collections import deque

        match_r: Dict[int, int] = {}
        dist: Dict[int, int] = {}
        inf = 10**12

        def bfs() -> bool:
            q = deque()
            for u in adj.keys():
                if u not in match_l:
                    dist[u] = 0
                    q.append(u)
                else:
                    dist[u] = inf
            reachable_free = False
            while q:
                u = q.popleft()
                for v in adj.get(u, []):
                    u2 = match_r.get(v, None)
                    if u2 is None:
                        reachable_free = True
                    elif dist.get(u2, inf) == inf:
                        dist[u2] = dist[u] + 1
                        q.append(u2)
            return reachable_free

        def dfs(u: int) -> bool:
            for v in adj.get(u, []):
                u2 = match_r.get(v, None)
                if u2 is None or (dist.get(u2, inf) == dist[u] + 1 and dfs(u2)):
                    match_l[u] = v
                    match_r[v] = u
                    return True
            dist[u] = inf
            return False

        match_l: Dict[int, int] = {}
        while bfs():
            for u in adj.keys():
                if u in match_l:
                    continue
                dfs(u)
        return match_l

    prctseq_by_county = load_2024_prctseq_by_county()
    out: Dict[Tuple[str, int], str] = {}
    for county_norm, pset in prctseq_by_county.items():
        county_fp = county_norm_to_fp.get(county_norm, "")
        if not county_fp:
            continue
        vset = vtd_ints_by_county.get(county_fp, set())
        if not vset or not pset:
            continue
        if county_fp in PRCTSEQ_OFFSET_DISABLED_COUNTYFPS:
            continue
        offsets = offset_candidates_by_county.get(county_fp, [])[: int(max_offsets)]
        if not offsets:
            continue

        adj: Dict[int, List[int]] = {}
        for p in sorted(pset):
            neighbors: List[int] = []
            seen: set = set()

            def add(v: int) -> None:
                if v in vset and v not in seen:
                    neighbors.append(v)
                    seen.add(v)

            for code in prctseq_name_candidates.get((county_fp, int(p)), []):
                if code and str(code).isdigit():
                    add(int(str(code)))

            exact = prctseq_exact_to_vtd.get((county_fp, int(p)), "")
            if exact and str(exact).isdigit():
                add(int(str(exact)))
            if int(p) in vset:
                add(int(p))
            for k in offsets:
                add(int(p) + int(k))
            if neighbors:
                adj[int(p)] = neighbors

        if not adj:
            continue
        matched = hopcroft_karp(adj)
        for p, v in matched.items():
            out[(county_fp, int(p))] = str(int(v)).zfill(6)
    return out


def prctseq_to_vtd(
    county_fp: str,
    seq_code6: str,
    offsets_by_county: Dict[str, List[int]],
    vtd_ints_by_county: Dict[str, set],
    prctseq_exact_to_vtd: Dict[Tuple[str, int], str],
) -> str:
    if not seq_code6 or not seq_code6.isdigit():
        return seq_code6
    seq_int = int(seq_code6)
    exact = prctseq_exact_to_vtd.get((county_fp, seq_int), "")
    if exact:
        return str(exact).zfill(6)
    vset = vtd_ints_by_county.get(county_fp, set())
    if not vset:
        return seq_code6
    if seq_int in vset:
        return str(seq_int).zfill(6)
    if county_fp in PRCTSEQ_OFFSET_DISABLED_COUNTYFPS:
        return seq_code6
    for k in offsets_by_county.get(county_fp, []):
        candidate = seq_int + int(k)
        if candidate in vset:
            return str(candidate).zfill(6)
    return seq_code6


def resolve_precinct_code(
    year: int,
    county_norm: str,
    county_fp: str,
    precinct_raw: str,
    prctseq_raw: str,
    to2024: Dict[Tuple[int, str, str], str],
    strict_to2020: Dict[Tuple[int, str, str], str],
    to2024_split_by_year: Dict[Tuple[int, str, str], str],
    to2024_split_any_year: Dict[Tuple[str, str], str],
    to2024_fuzzy_candidates: Dict[str, List[Tuple[str, str]]],
    offsets_by_county: Dict[str, List[int]],
    vtd_ints_by_county: Dict[str, set],
    prctseq_exact_to_vtd: Dict[Tuple[str, int], str],
    overlap_maps_by_src_year: Dict[int, Dict[Tuple[str, str], List[Tuple[str, float]]]],
    vtd_name_key_maps_by_src_year: Dict[int, Dict[Tuple[str, str], List[str]]],
    vtd20_name_key_map: Dict[Tuple[str, str], List[str]],
    vtd20_leading_code_map: Dict[Tuple[str, str], List[str]],
) -> str:
    def to_vtd(code6: str) -> str:
        """Convert PRCTSEQ-like codes to county-local VTD20 codes, rejecting invalid numerics."""
        out = prctseq_to_vtd(
            county_fp,
            str(code6 or "").zfill(6),
            offsets_by_county,
            vtd_ints_by_county,
            prctseq_exact_to_vtd,
        )
        if out and out.isdigit() and county_fp:
            vset = vtd_ints_by_county.get(county_fp, set())
            if vset and int(out) not in vset:
                return ""
        return out

    prctseq_candidate = ""
    if year == 2024:
        # For 2024 results, PRCTSEQ is a strong signal but offsets can mis-map in
        # counties where PRCTSEQ does not align linearly with VTD20 codes. Prefer
        # precinct-label -> VTD20 exact matches (below) when those are county-unique,
        # and only fall back to PRCTSEQ/offset mapping when label matching fails.
        p = norm_space(prctseq_raw)
        if p:
            prctseq_candidate = to_vtd(p)
        if is_non_geographic_precinct_name(precinct_raw):
            return f"NG-{norm_precinct_name(precinct_raw)[:20]}".replace(" ", "_")
    prec_norm = norm_precinct_name(precinct_raw)
    if not prec_norm:
        return ""
    override_code = legacy_precinct_override_vtd20_code(county_norm, prec_norm)
    if override_code:
        return override_code

    # Precinct labels are sometimes directly matchable to 2020 VTD names
    # (county-local and unique). Prefer these exact matches before older crosswalk
    # heuristics regardless of year (only accept when the candidate set is unique).
    if county_fp:
        for token in extract_leading_precinct_code_tokens(precinct_raw):
            candidates = vtd20_leading_code_map.get((county_fp, token), [])
            if len(candidates) == 1:
                out = to_vtd(candidates[0])
                if out:
                    return out
        # Prefer high-specificity keys first, but allow plain text keys when they
        # are county-unique (candidate set collapses to a single VTD code).
        # Avoid NUM:* keys because they are almost always ambiguous.
        allowed_prefixes = ("FULL:", "PAIR:", "TXTNUM:", "NUMTXT:", "TXT:")
        for key in extract_precinct_name_keys(precinct_raw):
            if not key.startswith(allowed_prefixes):
                continue
            candidates = vtd20_name_key_map.get((county_fp, key), [])
            if len(candidates) == 1:
                out = to_vtd(candidates[0])
                if out:
                    return out

    if year == 2024 and prctseq_candidate:
        return prctseq_candidate

    code = to2024.get((year, county_norm, prec_norm), "")
    if code:
        out = to_vtd(code)
        if out:
            return out

    strict_code = strict_to2020.get((year, county_norm, prec_norm), "")
    if strict_code:
        out = to_vtd(strict_code)
        if out:
            return out

    # Fallback: resolve by split key (e.g., "01-3") from year-specific then any-year crosswalk rows.
    split_keys = source_name_keys_for_overlap(precinct_raw)
    split_keys_crosswalk = [k for k in split_keys if is_strong_crosswalk_split_key(k)]
    for split_key in split_keys_crosswalk:
        split_code = to2024_split_by_year.get((year, county_norm, split_key), "")
        if not split_code:
            split_code = to2024_split_any_year.get((county_norm, split_key), "")
        if split_code:
            out = to_vtd(split_code)
            if out:
                return out

    # Fallback: conservative fuzzy match against county-local labels already mapped to 2024 PRCTSEQ.
    fuzzy_code = fuzzy_match_precinct_to_2024_code(
        county_norm=county_norm,
        precinct_norm=prec_norm,
        fuzzy_candidates=to2024_fuzzy_candidates,
    )
    if fuzzy_code:
        out = to_vtd(fuzzy_code)
        if out:
            return out

    # Fallback: leading numeric precinct labels (e.g., "25 MILLENNIUM", "04 WILL BLOUNT MID")
    # often correspond to PRCTSEQ identifiers.
    mnum = re.match(r"^\s*(\d{1,3})\b", prec_norm)
    if mnum:
        seq_guess = str(int(mnum.group(1))).zfill(6)
        guessed = prctseq_to_vtd(
            county_fp, seq_guess, offsets_by_county, vtd_ints_by_county, prctseq_exact_to_vtd
        )
        if guessed and guessed.isdigit() and int(guessed) in vtd_ints_by_county.get(county_fp, set()):
            return guessed

    # Fallback: historical VTD name -> 2020 VTD via overlap (2000/2010 sources).
    overlap_code = resolve_precinct_to_2020_code_from_overlap(
        year=year,
        county_fp=county_fp,
        code_numeric="",
        code_label=precinct_raw,
        overlap_maps_by_src_year=overlap_maps_by_src_year,
        vtd_name_key_maps_by_src_year=vtd_name_key_maps_by_src_year,
    )
    if overlap_code:
        out = to_vtd(overlap_code)
        if out:
            return out

    # Fallback: direct 2020 VTD name-key lookup when 2020 VTD zip is present locally.
    if county_fp and vtd20_name_key_map:
        for split_key in split_keys:
            candidates = vtd20_name_key_map.get((county_fp, split_key), [])
            if len(candidates) == 1:
                out = to_vtd(candidates[0])
                if out:
                    return out

    if is_non_geographic_precinct_name(precinct_raw):
        return f"NG-{prec_norm[:20]}".replace(" ", "_")
    return f"UNM-{prec_norm[:20]}".replace(" ", "_")


def build() -> dict:
    csv_files = sorted(DATA_DIR.glob("*__tn__*__precinct.csv"))
    only_year = os.environ.get("TNPRECINCTMAP_ONLY_YEAR")
    if only_year:
        csv_files = [path for path in csv_files if int(path.name[:4]) == int(only_year)]
    if not csv_files:
        raise RuntimeError("No TN precinct CSV files found in Data/")

    district_result_overrides = load_district_result_overrides()

    county_norm_to_fp, _fp_to_county_norm = load_county_maps()
    overlay_labels_by_county = load_precinct_overlay_labels_by_county()
    overlay_labels_all_sorted = sorted(
        label
        for labels in overlay_labels_by_county.values()
        for label in labels
    )
    to2024 = load_precinct_to_2024_map()
    strict_to2020 = load_blockweighted_strict_to_vtd20_map()
    weighted_to2020 = load_blockweighted_weighted_to_vtd20_map()
    to2024_split_by_year, to2024_split_any_year = build_precinct_split_key_maps(to2024)
    to2024_fuzzy_candidates = build_precinct_fuzzy_candidates(to2024)
    district_weights, county_district_weights = build_district_weight_maps()
    state_house_2024_prctseq_weights = {}
    state_senate_2024_prctseq_weights = {}
    shelby_2026_vtd_by_seq = {}
    shelby_2026_senate_district_by_vtd = {}
    shelby_rdh_path = DATA_DIR / "crosswalks" / "tn_2026_shelby_senate_rdh_districts.csv"
    if (DATA_DIR / "20261103__tn__general__senate__precinct.csv").exists() and not shelby_rdh_path.exists():
        raise FileNotFoundError(f"Missing required 2026 Shelby Senate district crosswalk: {shelby_rdh_path}")
    if shelby_rdh_path.exists():
        with shelby_rdh_path.open("r", encoding="utf-8-sig", newline="") as f:
            for item in csv.DictReader(f):
                if item["county_norm"] != "SHELBY":
                    continue
                seq = norm_space(item["prctseq"]).zfill(6)
                vtd = norm_space(item["vtd20"]).zfill(6)
                district = normalize_district_code(item["state_senate_district"])
                if seq in shelby_2026_vtd_by_seq or vtd in shelby_2026_senate_district_by_vtd:
                    raise ValueError(f"Duplicate 2026 Shelby precinct assignment: {seq}, {vtd}")
                shelby_2026_vtd_by_seq[seq] = vtd
                shelby_2026_senate_district_by_vtd[vtd] = district
        if len(shelby_2026_vtd_by_seq) != 142:
            raise ValueError("Expected 142 unique 2026 Shelby precinct assignments")
    urban_2026_counties = {"SHELBY", "DAVIDSON", "KNOX", "HAMILTON", "RUTHERFORD", "WILLIAMSON", "MONTGOMERY", "SUMNER", "WILSON", "BLOUNT", "WASHINGTON", "MAURY", "SULLIVAN"}
    precinct_2024_name_by_seq = {}
    with (DATA_DIR / "20241105__tn__general__precinct.csv").open(encoding="utf-8-sig", newline="") as f:
        for item in csv.DictReader(f):
            county = norm_county(item["COUNTY"])
            if county in urban_2026_counties and item["PRCTSEQ"].isdigit():
                precinct_2024_name_by_seq[(county, item["PRCTSEQ"].zfill(6))] = norm_precinct_name(item["PRECINCT"])
    house_to_senate_weights = {}
    state_senate_2024_prctseq_weights_derived = {}
    if gpd is not None:
        state_house_2024_prctseq_weights = build_2024_state_house_prctseq_district_weights_raw(
            county_norm_to_fp
        )
        state_senate_2024_prctseq_weights = build_2024_state_senate_prctseq_district_weights_raw(
            county_norm_to_fp
        )
        house_to_senate_weights = build_state_house_to_state_senate_weights()
        state_senate_2024_prctseq_weights_derived = derive_state_senate_prctseq_weights_from_state_house(
            state_house_prctseq_weights=state_house_2024_prctseq_weights,
            house_to_senate_weights=house_to_senate_weights,
        )
    overlap_maps_by_src_year = {
        2000: load_vtd_overlap_to_2020_map(
            DATA_DIR / "crosswalks" / "tn_vtd00_to_vtd20_overlap.csv",
            src_code_width=4,
        ),
        2010: load_vtd_overlap_to_2020_map(
            DATA_DIR / "crosswalks" / "tn_vtd10_to_vtd20_overlap.csv",
            src_code_width=4,
        ),
    }
    vtd_name_key_maps_by_src_year = {
        2000: load_vtd_name_key_map(2000),
        2010: load_vtd_name_key_map(2010),
    }
    vtd20_name_key_map = load_vtd20_name_key_map()
    vtd20_leading_code_map = load_vtd20_leading_code_map()
    prctseq_exact_to_vtd = build_2024_prctseq_to_vtd_lookup(
        county_norm_to_fp=county_norm_to_fp,
        vtd20_name_key_map=vtd20_name_key_map,
        vtd20_leading_code_map=vtd20_leading_code_map,
    )
    prctseq_name_candidates = build_2024_prctseq_to_vtd_candidates(
        county_norm_to_fp=county_norm_to_fp,
        vtd20_name_key_map=vtd20_name_key_map,
        vtd20_leading_code_map=vtd20_leading_code_map,
    )
    prctseq_exact_to_vtd.update(load_prctseq_to_vtd20_overrides())
    prctseq_offsets_by_county, vtd_ints_by_county, prctseq_offset_candidates_by_county = build_prctseq_offsets(
        county_norm_to_fp, district_weights, prctseq_exact_to_vtd
    )

    # Build a collision-free PRCTSEQ -> VTD20 assignment and merge it into the "exact" map.
    # This stabilizes statewide 2024 precinct slices by preventing multiple PRCTSEQ values
    # from collapsing onto the same VTD code due to offset ambiguity.
    prctseq_unique_to_vtd = build_prctseq_unique_to_vtd_map(
        county_norm_to_fp=county_norm_to_fp,
        vtd_ints_by_county=vtd_ints_by_county,
        offset_candidates_by_county=prctseq_offset_candidates_by_county,
        prctseq_exact_to_vtd=prctseq_exact_to_vtd,
        prctseq_name_candidates=prctseq_name_candidates,
    )
    prctseq_exact_to_vtd.update(prctseq_unique_to_vtd)
    state_house_2024_vote_weights = build_2024_prctseq_district_weights_to_vtd(
        prctseq_weights=state_house_2024_prctseq_weights,
        offsets_by_county=prctseq_offsets_by_county,
        vtd_ints_by_county=vtd_ints_by_county,
        prctseq_exact_to_vtd=prctseq_exact_to_vtd,
    )
    state_senate_2024_vote_weights = build_2024_prctseq_district_weights_to_vtd(
        prctseq_weights=state_senate_2024_prctseq_weights,
        offsets_by_county=prctseq_offsets_by_county,
        vtd_ints_by_county=vtd_ints_by_county,
        prctseq_exact_to_vtd=prctseq_exact_to_vtd,
    )

    # Contest rows keyed by (contest, year, "COUNTY - CODE")
    contest_precinct: Dict[Tuple[str, int, str], Totals] = defaultdict(Totals)
    # Direct district office rows keyed by (scope, contest, year, district)
    direct_district: Dict[Tuple[str, str, int, str], Totals] = defaultdict(Totals)

    # Keep a thin cache of statewide precinct rows for district reaggregation.
    statewide_precinct_rows: List[Tuple[str, int, str, str, str, Totals]] = []
    # tuple: contest, year, county_norm, countyfp, code, Totals ref
    statewide_2024_prctseq: Dict[Tuple[str, str, str], Totals] = defaultdict(Totals)
    urban_2026_precinct_votes: Dict[Tuple[str, str, str], Totals] = defaultdict(Totals)
    # tuple: contest_type, countyfp, prctseq6
    direct_precinct_scope_votes: Dict[Tuple[str, int, str, str], Dict[str, float]] = defaultdict(
        lambda: defaultdict(float)
    )
    certified_county: Dict[Tuple[str, int, str], Dict[str, int]] = defaultdict(
        lambda: {field: 0 for field in PARTY_FIELDS}
    )
    candidate_party_votes: Dict[Tuple[str, int, str, str], int] = defaultdict(int)
    source_row_keys: Counter = Counter()
    join_precedence_stats: Dict[Tuple[str, int], Counter] = defaultdict(Counter)

    for row in iter_all_rows(csv_files):
        contest_type = infer_contest_type(row["office"])
        if not contest_type:
            continue
        county_norm = norm_county(row["county"])
        if not county_norm:
            continue
        county_fp = county_norm_to_fp.get(county_norm, "")
        party = party_bucket(row["party"])
        votes = float(row["votes"])
        candidate = row["candidate"]
        year = int(row["year"])

        if contest_type in COUNTY_PLUS_PRECINCT_CONTESTS:
            party_field = {
                "DEM": "dem_votes",
                "REP": "rep_votes",
                "OTHER": "other_votes",
            }[party]
            certified_county[(contest_type, year, county_norm)][party_field] += int(round(votes))
            candidate_key = norm_text(candidate)
            if candidate_key:
                candidate_party_votes[(contest_type, year, candidate_key, party)] += int(round(votes))
            source_row_keys[(
                contest_type,
                year,
                county_norm,
                norm_precinct_name(row["precinct"]),
                candidate_key,
                party,
            )] += 1

        # County+precinct contest slices for statewide races.
        if contest_type in COUNTY_PLUS_PRECINCT_CONTESTS:
            precinct_norm = norm_precinct_name(row["precinct"])
            # Shelby's 2026 Senate precinct names and PRCTSEQ values are unchanged
            # from 2024. Reuse the exact 2024 precinct-to-VTD20 crosswalk: the
            # generic 2026 name resolver otherwise collapses 142 precincts onto
            # a small set of VTDs and distorts SD31/32/33.
            is_2026_shelby_senate = (
                year == 2026 and contest_type == "us_senate" and county_norm == "SHELBY"
            )
            if is_2026_shelby_senate:
                shelby_vtd = shelby_2026_vtd_by_seq.get(norm_space(row["prctseq"]).zfill(6))
                if not shelby_vtd:
                    raise ValueError(f"Missing 2026 Shelby precinct assignment: {row['precinct']}")
                weighted_allocs = [(shelby_vtd, 1.0)]
            else:
                weighted_allocs = weighted_to2020.get((year, county_norm, precinct_norm), [])
            direct_code = ""
            # VTD20-era election precincts must get the first chance to join the
            # target Census VTD20 vintage directly.  Sending a directly matchable
            # precinct through an older-vintage crosswalk can smear votes across
            # district boundaries in split counties.  Historical weighted
            # crosswalks are therefore fallback-only for 2020-and-later sources.
            if year >= 2020 and not (is_2026_shelby_senate and weighted_allocs):
                resolved = resolve_precinct_code(
                    year=year,
                    county_norm=county_norm,
                    county_fp=county_fp,
                    precinct_raw=row["precinct"],
                    prctseq_raw=row["prctseq"],
                    to2024=to2024,
                    strict_to2020=strict_to2020,
                    to2024_split_by_year=to2024_split_by_year,
                    to2024_split_any_year=to2024_split_any_year,
                    to2024_fuzzy_candidates=to2024_fuzzy_candidates,
                    offsets_by_county=prctseq_offsets_by_county,
                    vtd_ints_by_county=vtd_ints_by_county,
                    prctseq_exact_to_vtd=prctseq_exact_to_vtd,
                    overlap_maps_by_src_year=overlap_maps_by_src_year,
                    vtd_name_key_maps_by_src_year=vtd_name_key_maps_by_src_year,
                    vtd20_name_key_map=vtd20_name_key_map,
                    vtd20_leading_code_map=vtd20_leading_code_map,
                )
                if resolved and resolved.isdigit():
                    direct_code = resolved.zfill(6)
            if direct_code:
                label = f"{county_norm} - {direct_code}"
                contest_precinct[(contest_type, year, label)].add(party, candidate, votes)
                join_precedence_stats[(contest_type, year)]["direct_vtd20_first_rows"] += 1
                join_precedence_stats[(contest_type, year)]["direct_vtd20_first_votes"] += int(round(votes))
            elif weighted_allocs:
                for code, weight in weighted_allocs:
                    if not code or float(weight) <= 0:
                        continue
                    label = f"{county_norm} - {code}"
                    key = (contest_type, year, label)
                    contest_precinct[key].add(party, candidate, votes * float(weight))
                join_precedence_stats[(contest_type, year)]["historical_crosswalk_fallback_rows"] += 1
                join_precedence_stats[(contest_type, year)]["historical_crosswalk_fallback_votes"] += int(round(votes))
            else:
                code = resolve_precinct_code(
                    year=year,
                    county_norm=county_norm,
                    county_fp=county_fp,
                    precinct_raw=row["precinct"],
                    prctseq_raw=row["prctseq"],
                    to2024=to2024,
                    strict_to2020=strict_to2020,
                    to2024_split_by_year=to2024_split_by_year,
                    to2024_split_any_year=to2024_split_any_year,
                    to2024_fuzzy_candidates=to2024_fuzzy_candidates,
                    offsets_by_county=prctseq_offsets_by_county,
                    vtd_ints_by_county=vtd_ints_by_county,
                    prctseq_exact_to_vtd=prctseq_exact_to_vtd,
                    overlap_maps_by_src_year=overlap_maps_by_src_year,
                    vtd_name_key_maps_by_src_year=vtd_name_key_maps_by_src_year,
                    vtd20_name_key_map=vtd20_name_key_map,
                    vtd20_leading_code_map=vtd20_leading_code_map,
                )
                if not code:
                    continue
                label = f"{county_norm} - {code}"
                key = (contest_type, year, label)
                contest_precinct[key].add(party, candidate, votes)
                join_precedence_stats[(contest_type, year)]["resolved_without_weighted_crosswalk_rows"] += 1
                join_precedence_stats[(contest_type, year)]["resolved_without_weighted_crosswalk_votes"] += int(round(votes))
            if year == 2024 and county_fp:
                seq_raw = norm_space(row["prctseq"])
                if seq_raw.isdigit():
                    statewide_2024_prctseq[(contest_type, county_fp, seq_raw.zfill(6))].add(
                        party, candidate, votes
                    )
            if year == 2026 and contest_type == "us_senate" and county_norm in urban_2026_counties:
                seq_raw = norm_space(row["prctseq"])
                if not seq_raw.isdigit():
                    raise ValueError(f"Missing 2026 urban precinct sequence: {county_norm} {row['precinct']}")
                urban_2026_precinct_votes[(county_norm, seq_raw.zfill(6), precinct_norm)].add(
                    party, candidate, votes
                )

        # Direct district office contest slices.
        scope = DISTRICT_SCOPE_BY_OFFICE_CONTEST.get(contest_type)
        if scope:
            district = parse_district(row["district"], row["office"])
            if district:
                dkey = (scope, contest_type, year, district)
                direct_district[dkey].add(party, candidate, votes)
                precinct_norm = norm_precinct_name(row["precinct"])
                if precinct_norm and not is_non_geographic_precinct_name(row["precinct"]):
                    hint_key = (scope, year, county_norm, precinct_norm)
                    direct_precinct_scope_votes[hint_key][district] += votes

    direct_precinct_scope_weights: Dict[Tuple[str, int, str, str], List[Tuple[str, float]]] = {}
    for key, dmap in direct_precinct_scope_votes.items():
        total = float(sum(v for v in dmap.values() if v > 0))
        if total <= 0:
            continue
        rows = sorted(
            ((str(d), float(v) / total) for d, v in dmap.items() if float(v) > 0),
            key=lambda x: x[1],
            reverse=True,
        )
        if rows:
            direct_precinct_scope_weights[key] = rows

    # Build contest JSON files + manifest.
    contest_manifest_files: List[dict] = []
    all_contest_rows_by_contest_year: Dict[Tuple[str, int], List[dict]] = {}
    county_audit_rows: List[dict] = []
    residual_fallbacks: List[dict] = []

    contests_present = sorted({(k[0], k[1]) for k in contest_precinct.keys()})
    for contest_type, year in contests_present:
        row_map: Dict[str, dict] = {}
        dem_total = 0
        rep_total = 0
        for (c_type, y, label), totals in sorted(contest_precinct.items(), key=lambda x: x[0][2]):
            if c_type != contest_type or y != year:
                continue
            row_out = totals.as_precinct_row(label)
            row_map[label] = row_out
            dem_total += row_out["dem_votes"]
            rep_total += row_out["rep_votes"]

        contest_targets = {
            county: dict(values)
            for (target_contest, target_year, county), values in certified_county.items()
            if target_contest == contest_type and target_year == year
        }
        contest_audits, contest_fallbacks = reconcile_county_rows(
            row_map, contest_targets, contest_type, year
        )
        county_audit_rows.extend(contest_audits)
        residual_fallbacks.extend(contest_fallbacks)
        dem_total = sum(int(r.get("dem_votes", 0) or 0) for r in row_map.values())
        rep_total = sum(int(r.get("rep_votes", 0) or 0) for r in row_map.values())

        # Ensure statewide precinct contest files include every precinct polygon from the
        # overlay so the UI can display explicit zero/no-return precincts instead of
        # silently omitting unmatched geometry keys.
        synthetic_rows_added = 0
        if contest_type in COUNTY_PLUS_PRECINCT_CONTESTS:
            zero_totals = Totals()
            for label in overlay_labels_all_sorted:
                if label in row_map:
                    continue
                row_map[label] = zero_totals.as_precinct_row(label)
                synthetic_rows_added += 1

        rows = [row_map[label] for label in sorted(row_map.keys())]
        # District reallocation should only consume rows with actual votes.
        all_contest_rows_by_contest_year[(contest_type, year)] = [
            r for r in rows if float(r.get("total_votes", 0)) > 0
        ]

        file_name = f"{contest_type}_{year}.json"
        payload = {
            "contest_type": contest_type,
            "year": year,
            "meta": {
                "source": "tn_precinct_csv_to_2024_precinct_ids",
                "rows": len(rows),
                "synthetic_zero_rows_added": synthetic_rows_added,
            },
            "rows": rows,
        }
        write_json(CONTESTS_DIR / file_name, payload)
        contest_manifest_files.append(
            {
                "year": year,
                "contest_type": contest_type,
                "file": file_name,
                "rows": len(rows),
                "dem_total": int(dem_total),
                "rep_total": int(rep_total),
                "major_party_contested": bool(dem_total > 0 and rep_total > 0),
            }
        )

    # Build statewide contest -> district scope files via precinct district-weights.
    statewide_district: Dict[Tuple[str, str, int, str], Totals] = defaultdict(Totals)
    statewide_alloc_stats: Dict[Tuple[str, str, int], dict] = defaultdict(
        lambda: {
            "rows": 0,
            "direct_rows": 0,
            "overlap_rows": 0,
            "non_geo_rows": 0,
            "county_fallback_rows": 0,
            "dropped_rows": 0,
            "votes_total": 0.0,
            "votes_direct": 0.0,
            "votes_overlap": 0.0,
            "votes_non_geo": 0.0,
            "votes_fallback": 0.0,
            "votes_dropped": 0.0,
        }
    )
    unresolved_unm_vote_by_bucket: Dict[Tuple[str, str, int, str, str], float] = defaultdict(float)

    for (contest_type, year), rows in all_contest_rows_by_contest_year.items():
        if contest_type not in COUNTY_PLUS_PRECINCT_CONTESTS:
            continue
        # Running county+scope vote distribution from already-mapped geographic rows.
        # Used to place administrative/non-geographic buckets more realistically than
        # county-area fallback, especially in urban counties.
        county_scope_geo_vote_accum: Dict[Tuple[str, str], Dict[str, float]] = defaultdict(
            lambda: defaultdict(float)
        )
        for r in rows:
            label = norm_space(r.get("county", ""))
            if " - " not in label:
                continue
            county_norm, code = label.split(" - ", 1)
            county_norm = norm_county(county_norm)
            code_raw = norm_space(code)
            code_numeric = code_raw.zfill(6) if re.fullmatch(r"\d+", code_raw) else ""
            county_fp = county_norm_to_fp.get(county_norm, "")
            if not county_fp:
                continue

            dem_votes = float(r.get("dem_votes", 0))
            rep_votes = float(r.get("rep_votes", 0))
            other_votes = float(r.get("other_votes", 0))
            dem_cand = r.get("dem_candidate", "")
            rep_cand = r.get("rep_candidate", "")

            for scope in STATEWIDE_DISTRICT_SCOPES:
                if scope in {"state_house", "state_senate"} and int(year) == 2024:
                    continue
                if scope == "state_house" and contest_type == "us_senate" and int(year) == 2026 and county_norm in urban_2026_counties:
                    continue
                stat_key = (scope, contest_type, year)
                stat = statewide_alloc_stats[stat_key]
                stat["rows"] += 1

                wmap = district_weights.get(scope, {})
                allocs = wmap.get((county_fp, code_numeric), []) if code_numeric else []
                source = "overlay_direct" if allocs else ""
                if scope == "state_senate" and contest_type == "us_senate" and year == 2026 and county_norm == "SHELBY":
                    district = shelby_2026_senate_district_by_vtd.get(code_numeric, "")
                    if district:
                        allocs = [(district, 1.0)]
                        source = "rdh_precinct_direct"
                is_non_geo_bucket = code_raw.startswith("NG-")
                is_unmapped_label_bucket = code_raw.startswith("UNM-")
                is_unmapped_non_geo = is_unmapped_label_bucket and is_unmapped_non_geo_bucket(code_raw)
                is_low_seq_numeric = bool(
                    code_numeric and code_numeric.isdigit() and int(code_numeric) < 1000
                )
                county_allocs = county_district_weights.get(scope, {}).get(county_fp, [])
                is_single_district_county = len(county_allocs) == 1
                votes_total = dem_votes + rep_votes + other_votes
                stat["votes_total"] += votes_total

                if not allocs:
                    allocs = remap_precinct_code_to_2020_vtd_allocations(
                        year=year,
                        county_fp=county_fp,
                        code_numeric=code_numeric,
                        code_label=code_raw,
                        scope_precinct_weights=wmap,
                        overlap_maps_by_src_year=overlap_maps_by_src_year,
                        vtd_name_key_maps_by_src_year=vtd_name_key_maps_by_src_year,
                    )
                    source = "overlay_overlap" if allocs else "county_fallback"
                if not allocs and is_unmapped_label_bucket and scope in {"state_house", "state_senate"}:
                    hint_precinct_norm = norm_precinct_name(code_raw[4:].replace("_", " "))
                    hint_allocs = direct_precinct_scope_weights.get(
                        (scope, int(year), county_norm, hint_precinct_norm),
                        [],
                    )
                    if hint_allocs:
                        allocs = hint_allocs
                        source = "hint_direct"
                if not allocs and (is_non_geo_bucket or is_unmapped_non_geo):
                    geo_dist = county_scope_geo_vote_accum.get((scope, county_fp), {})
                    geo_total = float(sum(v for v in geo_dist.values() if v > 0))
                    if geo_total > 0:
                        allocs = sorted(
                            (
                                (str(d), float(v) / geo_total)
                                for d, v in geo_dist.items()
                                if float(v) > 0
                            ),
                            key=lambda x: x[1],
                            reverse=True,
                        )
                        source = "non_geo_fallback" if allocs else source
                if not allocs and (is_non_geo_bucket or is_unmapped_non_geo):
                    allocs = county_allocs
                    source = "non_geo_fallback" if allocs else "dropped"
                if not allocs and (is_unmapped_label_bucket or is_low_seq_numeric) and is_single_district_county:
                    allocs = county_allocs
                    source = "county_fallback" if allocs else "dropped"
                if (
                    not allocs
                    and (is_unmapped_label_bucket or is_low_seq_numeric)
                    and votes_total <= SMALL_UNMAPPED_ROW_VOTE_FALLBACK_MAX
                ):
                    allocs = county_allocs
                    source = "county_fallback" if allocs else "dropped"
                allow_county_fallback = not (
                    is_non_geo_bucket or is_unmapped_label_bucket or is_low_seq_numeric
                )
                if not allocs and allow_county_fallback:
                    allocs = county_allocs
                    source = "county_fallback" if allocs else "dropped"
                if not allocs:
                    if is_unmapped_label_bucket:
                        unresolved_unm_vote_by_bucket[
                            (scope, contest_type, int(year), county_norm, code_raw)
                        ] += votes_total
                    stat["dropped_rows"] += 1
                    stat["votes_dropped"] += votes_total
                    continue

                allocs = maybe_apply_overlap_dominant_assignment(
                    scope=scope,
                    county_fp=county_fp,
                    year=int(year),
                    source=source,
                    allocs=allocs,
                )

                if source in {"overlay_direct", "hint_direct", "rdh_precinct_direct"}:
                    stat["direct_rows"] += 1
                    stat["votes_direct"] += votes_total
                elif source == "overlay_overlap":
                    stat["overlap_rows"] += 1
                    stat["votes_overlap"] += votes_total
                elif source == "non_geo_fallback":
                    stat["non_geo_rows"] += 1
                    stat["votes_non_geo"] += votes_total
                else:
                    stat["county_fallback_rows"] += 1
                    stat["votes_fallback"] += votes_total

                for district, w in allocs:
                    key = (scope, contest_type, year, district)
                    node = statewide_district[key]
                    node.add("DEM", dem_cand, dem_votes * w)
                    node.add("REP", rep_cand, rep_votes * w)
                    node.add("OTHER", "", other_votes * w)

                    if source in {"overlay_direct", "overlay_overlap", "rdh_precinct_direct"} and not (
                        is_non_geo_bucket or is_unmapped_non_geo
                    ):
                        county_scope_geo_vote_accum[(scope, county_fp)][str(district)] += votes_total * float(w)

    # Preserve urban 2026 precinct identities when assigning legislative districts.
    # Several 2020 VTDs combine or split election precincts across House lines.
    for (county_norm, seq_code, precinct_norm), totals in urban_2026_precinct_votes.items():
        county_fp = county_norm_to_fp[county_norm]
        same_2024_precinct = precinct_2024_name_by_seq.get((county_norm, seq_code)) == precinct_norm
        for scope, direct_weights in (("state_house", state_house_2024_prctseq_weights),):
            stat = statewide_alloc_stats[(scope, "us_senate", 2026)]
            stat["rows"] += 1
            votes_total = totals.dem + totals.rep + totals.other
            stat["votes_total"] += votes_total
            allocs = direct_weights.get((county_fp, seq_code), []) if same_2024_precinct else []
            source = "prctseq_direct" if allocs else ""
            if not allocs:
                vtds = weighted_to2020.get((2024, county_norm, precinct_norm), [])
                if not vtds:
                    vtds = weighted_to2020.get((2026, county_norm, precinct_norm), [])
                by_district = defaultdict(float)
                for vtd, precinct_weight in vtds:
                    for district, district_weight in district_weights.get(scope, {}).get((county_fp, vtd), []):
                        by_district[district] += precinct_weight * district_weight
                weight_sum = sum(by_district.values())
                if weight_sum > 0:
                    allocs = [(district, weight / weight_sum) for district, weight in by_district.items()]
                    source = "overlay_overlap"
            if not allocs:
                allocs = county_district_weights.get(scope, {}).get(county_fp, [])
                source = "county_fallback"
            if not allocs:
                raise ValueError(f"No urban 2026 {scope} assignment: {county_norm} {precinct_norm}")
            if source == "prctseq_direct":
                stat["direct_rows"] += 1
                stat["votes_direct"] += votes_total
            elif source == "overlay_overlap":
                stat["overlap_rows"] += 1
                stat["votes_overlap"] += votes_total
            else:
                stat["county_fallback_rows"] += 1
                stat["votes_fallback"] += votes_total
            dem_cand = totals.dem_cands.most_common(1)[0][0] if totals.dem_cands else ""
            rep_cand = totals.rep_cands.most_common(1)[0][0] if totals.rep_cands else ""
            for district, weight in allocs:
                node = statewide_district[(scope, "us_senate", 2026, district)]
                node.add("DEM", dem_cand, totals.dem * weight)
                node.add("REP", rep_cand, totals.rep * weight)
                node.add("OTHER", "", totals.other * weight)

    # For 2024 statewide contests, allocate to legislative districts directly by PRCTSEQ
    # using 2024 legislative district rows to avoid PRCTSEQ->VTD remap distortion.
    legislative_2024_scope_weights = {
        "state_house": (state_house_2024_prctseq_weights, state_house_2024_vote_weights),
        "state_senate": (state_senate_2024_prctseq_weights, state_senate_2024_vote_weights),
    }
    for scope, (prctseq_weights, vtd_weights) in legislative_2024_scope_weights.items():
        for (contest_type, county_fp, seq_code), totals in statewide_2024_prctseq.items():
            if contest_type not in COUNTY_PLUS_PRECINCT_CONTESTS:
                continue
            stat_key = (scope, contest_type, 2024)
            stat = statewide_alloc_stats[stat_key]
            stat["rows"] += 1

            dem_votes = float(totals.dem)
            rep_votes = float(totals.rep)
            other_votes = float(totals.other)
            votes_total = dem_votes + rep_votes + other_votes
            stat["votes_total"] += votes_total
            dem_cand = totals.dem_cands.most_common(1)[0][0] if totals.dem_cands else ""
            rep_cand = totals.rep_cands.most_common(1)[0][0] if totals.rep_cands else ""

            allocs = prctseq_weights.get((county_fp, seq_code), [])
            source = "prctseq_direct" if allocs else ""
            if (
                not allocs
                and scope == "state_senate"
                and county_fp in DERIVE_STATE_SENATE_2024_FROM_STATE_HOUSE_COUNTYFPS
            ):
                allocs = state_senate_2024_prctseq_weights_derived.get((county_fp, seq_code), [])
                if allocs:
                    source = "prctseq_derived"
            forced_overlap_districts = FORCE_OVERLAP_2024_DISTRICTS.get(scope, set())
            if allocs and forced_overlap_districts:
                touches_forced = any(
                    str(district) in forced_overlap_districts for district, _w in allocs
                )
                if touches_forced:
                    # Drop direct PRCTSEQ-derived rows for targeted districts and
                    # intentionally use overlap/VTD allocation path instead.
                    allocs = []
                    source = ""
            if not allocs:
                vtd_code = prctseq_to_vtd(
                    county_fp=county_fp,
                    seq_code6=seq_code,
                    offsets_by_county=prctseq_offsets_by_county,
                    vtd_ints_by_county=vtd_ints_by_county,
                    prctseq_exact_to_vtd=prctseq_exact_to_vtd,
                )
                if vtd_code and vtd_code.isdigit():
                    allocs = vtd_weights.get((county_fp, vtd_code.zfill(6)), [])
                    if not allocs:
                        allocs = district_weights.get(scope, {}).get((county_fp, vtd_code.zfill(6)), [])
                    if allocs:
                        source = "overlay_overlap"
            if not allocs:
                allocs = county_district_weights.get(scope, {}).get(county_fp, [])
                source = "county_fallback" if allocs else "dropped"
            if not allocs:
                stat["dropped_rows"] += 1
                stat["votes_dropped"] += votes_total
                continue

            allocs = maybe_apply_overlap_dominant_assignment(
                scope=scope,
                county_fp=county_fp,
                year=int(year),
                source=source,
                allocs=allocs,
            )

            if source in {"prctseq_direct", "prctseq_derived"}:
                stat["direct_rows"] += 1
                stat["votes_direct"] += votes_total
            elif source == "overlay_overlap":
                stat["overlap_rows"] += 1
                stat["votes_overlap"] += votes_total
            else:
                stat["county_fallback_rows"] += 1
                stat["votes_fallback"] += votes_total

            for district, w in allocs:
                key = (scope, contest_type, 2024, district)
                node = statewide_district[key]
                node.add("DEM", dem_cand, dem_votes * w)
                node.add("REP", rep_cand, rep_votes * w)
                node.add("OTHER", "", other_votes * w)

    # Build district files + manifest (direct + statewide-reallocated).
    district_manifest_files: List[dict] = []
    district_reconciliation_rows: List[dict] = []
    grouped: Dict[Tuple[str, str, int], Dict[str, Totals]] = defaultdict(dict)

    for (scope, contest_type, year, district), totals in direct_district.items():
        grouped[(scope, contest_type, year)][district] = totals
    for (scope, contest_type, year, district), totals in statewide_district.items():
        grouped[(scope, contest_type, year)][district] = totals

    for (scope, contest_type, year), dmap in sorted(grouped.items()):
        results = {}
        dem_total = 0
        rep_total = 0
        override_districts = {
            district
            for (o_scope, o_contest, o_year, district) in district_result_overrides.keys()
            if o_scope == scope and o_contest == contest_type and o_year == int(year)
        }
        district_keys = set(dmap.keys()).union(override_districts)
        for district in sorted(district_keys, key=lambda d: int(d)):
            base_totals = dmap.get(district)
            override = district_result_overrides.get(
                (scope, contest_type, int(year), str(int(district)))
            )
            if override:
                row = district_result_from_override(override, base_totals)
            elif base_totals:
                row = base_totals.as_district_result()
            else:
                continue
            results[str(int(district))] = row
            dem_total += row["dem_votes"]
            rep_total += row["rep_votes"]

        if contest_type in COUNTY_PLUS_PRECINCT_CONTESTS and results:
            statewide_targets = {field: 0 for field in PARTY_FIELDS}
            for (target_contest, target_year, _county), values in certified_county.items():
                if target_contest == contest_type and target_year == year:
                    for field in PARTY_FIELDS:
                        statewide_targets[field] += int(values[field])
            reconciliation = reconcile_district_results(results, statewide_targets)
            reconciliation.update({"scope": scope, "contest_type": contest_type, "year": year})
            district_reconciliation_rows.append(reconciliation)
            dem_total = reconciliation["after"]["dem_votes"]
            rep_total = reconciliation["after"]["rep_votes"]

        file_name = f"{scope}_{contest_type}_{year}.json"
        alloc = statewide_alloc_stats.get((scope, contest_type, year))
        coverage_pct = 100.0
        direct_row_pct = 0.0
        overlap_row_pct = 0.0
        non_geo_row_pct = 0.0
        county_fallback_row_pct = 0.0
        dropped_row_pct = 0.0
        direct_vote_pct = 0.0
        overlap_vote_pct = 0.0
        non_geo_vote_pct = 0.0
        county_fallback_vote_pct = 0.0
        dropped_vote_pct = 0.0
        if alloc:
            rows_total = float(alloc["rows"])
            votes_total = float(alloc["votes_total"])
            votes_alloc = float(
                alloc["votes_direct"]
                + alloc["votes_overlap"]
                + alloc["votes_non_geo"]
                + alloc["votes_fallback"]
            )
            if rows_total > 0:
                direct_row_pct = (float(alloc["direct_rows"]) / rows_total) * 100.0
                overlap_row_pct = (float(alloc["overlap_rows"]) / rows_total) * 100.0
                non_geo_row_pct = (float(alloc["non_geo_rows"]) / rows_total) * 100.0
                county_fallback_row_pct = (
                    float(alloc["county_fallback_rows"]) / rows_total
                ) * 100.0
                dropped_row_pct = (float(alloc["dropped_rows"]) / rows_total) * 100.0
            if votes_total > 0:
                coverage_pct = (votes_alloc / votes_total) * 100.0
                direct_vote_pct = (float(alloc["votes_direct"]) / votes_total) * 100.0
                overlap_vote_pct = (float(alloc["votes_overlap"]) / votes_total) * 100.0
                non_geo_vote_pct = (float(alloc["votes_non_geo"]) / votes_total) * 100.0
                county_fallback_vote_pct = (
                    float(alloc["votes_fallback"]) / votes_total
                ) * 100.0
                dropped_vote_pct = (float(alloc["votes_dropped"]) / votes_total) * 100.0

        payload = {
            "scope": scope,
            "contest_type": contest_type,
            "year": year,
            "meta": {
                "source": (
                    "tn_precinct_csv_district_aggregation_with_shelby_rdh_precinct_crosswalk"
                    if scope == "state_senate" and contest_type == "us_senate" and year == 2026
                    else "tn_precinct_csv_district_aggregation_with_2024_urban_house_precincts"
                    if scope == "state_house" and contest_type == "us_senate" and year == 2026
                    else "tn_precinct_csv_district_aggregation"
                ),
                "match_coverage_pct": round(coverage_pct, 4),
                "direct_precinct_row_pct": round(direct_row_pct, 4),
                "overlap_precinct_row_pct": round(overlap_row_pct, 4),
                "non_geo_row_pct": round(non_geo_row_pct, 4),
                "county_fallback_row_pct": round(county_fallback_row_pct, 4),
                "dropped_row_pct": round(dropped_row_pct, 4),
                "direct_precinct_vote_pct": round(direct_vote_pct, 4),
                "overlap_precinct_vote_pct": round(overlap_vote_pct, 4),
                "non_geo_vote_pct": round(non_geo_vote_pct, 4),
                "county_fallback_vote_pct": round(county_fallback_vote_pct, 4),
                "dropped_vote_pct": round(dropped_vote_pct, 4),
                "districts": len(results),
            },
            "general": {"results": results},
        }
        write_json(DISTRICT_DIR / file_name, payload)
        district_manifest_files.append(
            {
                "scope": scope,
                "year": year,
                "contest_type": contest_type,
                "file": file_name,
                "districts": len(results),
                "dem_total": int(dem_total),
                "rep_total": int(rep_total),
                "major_party_contested": bool(dem_total > 0 and rep_total > 0),
            }
        )

    contests_manifest = {
        "files": sorted(contest_manifest_files, key=lambda x: (x["contest_type"], x["year"]))
    }
    district_manifest = {
        "files": sorted(
            district_manifest_files,
            key=lambda x: (x["scope"], x["contest_type"], x["year"]),
        )
    }
    write_json(CONTESTS_DIR / "manifest.json", contests_manifest)
    write_json(DISTRICT_DIR / "manifest.json", district_manifest)

    unm_rows = [
        {
            "scope": scope,
            "contest_type": contest_type,
            "year": year,
            "county_norm": county_norm,
            "code": code,
            "dropped_votes": round(votes, 3),
        }
        for (scope, contest_type, year, county_norm, code), votes in sorted(
            unresolved_unm_vote_by_bucket.items(),
            key=lambda kv: kv[1],
            reverse=True,
        )
    ]
    write_json(
        DISTRICT_DIR / "unresolved_unm_buckets.json",
        {
            "generated_by": "build_tn_contests.py",
            "rows": unm_rows,
            "count": len(unm_rows),
        },
    )

    candidate_parties: Dict[Tuple[str, int, str], set] = defaultdict(set)
    for (contest_type, year, candidate, party), votes in candidate_party_votes.items():
        if votes > 0:
            candidate_parties[(contest_type, year, candidate)].add(party)
    party_classification_flags = [
        {
            "contest_type": contest_type,
            "year": year,
            "candidate": candidate,
            "parties": sorted(parties),
            "flag": "candidate_assigned_to_multiple_party_buckets",
        }
        for (contest_type, year, candidate), parties in sorted(candidate_parties.items())
        if "DEM" in parties and "REP" in parties
    ]
    duplicate_source_rows = [
        {
            "contest_type": key[0],
            "year": key[1],
            "county": key[2],
            "precinct": key[3],
            "candidate": key[4],
            "party": key[5],
            "occurrences": count,
            "flag": "duplicated_source_precinct_candidate_row",
        }
        for key, count in source_row_keys.items()
        if count > 1
    ]
    statewide_targets_audit: List[dict] = []
    for contest_type, year in sorted({(k[0], k[1]) for k in certified_county}):
        totals = {field: 0 for field in PARTY_FIELDS}
        for (c, y, _county), values in certified_county.items():
            if c == contest_type and y == year:
                for field in PARTY_FIELDS:
                    totals[field] += int(values[field])
        statewide_targets_audit.append({"contest_type": contest_type, "year": year, **totals})
    audit_payload = {
        "generated_by": "build_tn_contests.py",
        "methodology": "county_constrained_party_specific_largest_remainder",
        "county_rows": county_audit_rows,
        "district_reconciliation": district_reconciliation_rows,
        "residual_fallbacks": residual_fallbacks,
        "party_classification_flags": party_classification_flags,
        "duplicate_source_rows": duplicate_source_rows,
        "statewide_certified_targets": statewide_targets_audit,
        "join_precedence_stats": [
            {"contest_type": contest_type, "year": year, **dict(stats)}
            for (contest_type, year), stats in sorted(join_precedence_stats.items())
        ],
        "summary": {
            "county_rows": len(county_audit_rows),
            "county_rows_flagged": sum(1 for row in county_audit_rows if row.get("flags")),
            "residual_fallbacks": len(residual_fallbacks),
            "party_classification_flags": len(party_classification_flags),
            "duplicate_source_rows": len(duplicate_source_rows),
        },
    }
    write_json(AUDIT_PATH, audit_payload)

    def display_path(path: Path) -> str:
        try:
            return str(path.relative_to(ROOT))
        except ValueError:
            return str(path)

    summary = {
        "contest_files": len(contest_manifest_files),
        "district_files": len(district_manifest_files),
        "contest_manifest_path": display_path(CONTESTS_DIR / "manifest.json"),
        "district_manifest_path": display_path(DISTRICT_DIR / "manifest.json"),
        "audit_path": display_path(AUDIT_PATH),
    }
    return summary


def main() -> None:
    summary = build()
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
