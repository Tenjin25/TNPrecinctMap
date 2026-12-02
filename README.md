# Volunteer State Election Atlas (Tennessee Election Atlas)

Interactive Tennessee election map focused on county, district, and precinct analysis with a newsroom-style county storytelling panel.

This project runs as a single-page app from `index.html` and reads local data assets from `Data/`.

## Official historical VTD archive (October 2026)

Election-date precinct geography now comes from the statewide historical VTD archive supplied by the Tennessee Comptroller of the Treasury and credited to the Comptroller and Tennessee county election commissions. The expected local input is `Data/VTD_Shamar.zip`; it is intentionally ignored because it is approximately 664 MB and must not be committed. Its SHA-256, all 29 shapefile layers, fields, CRS, county coverage, validity, and provenance are recorded in `Data/reports/official_vtd_inventory.json` and `.csv`.

Run `Scripts/integrate_official_vtd_archive.py --archive Data/VTD_Shamar.zip --block-dir Data` before the contest builders. The script preserves the ZIP, repairs invalid geometry with `make_valid`, writes local normalized EPSG:5070 GeoPackages under the ignored `Data/raw/official_vtd_normalized/` directory, and builds compact year-specific precinct-to-VTD20 crosswalks. Official polygons are the precinct authority. Matching prefers the county-local precinct code printed in the official label, including equivalent `1-1`/`101` forms, then exact normalized names and reviewable fuzzy names. The repository's NHGIS 2000→2010→2020 block crosswalk chain is used only to translate official polygons to modern district-line inputs. A 99.9% dominant overlap is treated as whole-precinct; meaningful splits retain block-derived weights. Uncertain names and non-geographic voting buckets are emitted separately and are never silently forced. The archive's nonstandard `-nan(ind)` values occur only in unused legacy percentage fields; their known GDAL conversion warning is suppressed without hiding other warnings.

The priority November general layers are 2008, 2012, 2014, 2016, 2018, 2020, 2022, and 2024. The improved code-prefix pass links 1,649 of 2,099 geographic/non-geographic 2012 result labels directly to official features; 418 remain unmatched and 32 are explicitly non-geographic. Current congressional/House/Senate outputs use the enacted 2022 geometries. The 2026 mode has a distinct congressional plan; Tennessee House and Senate remain on the same enacted 2022 geometries, so their validated values are shared rather than represented as fictional separate lines. See `Data/reports/official_vtd_match_summary.json`, `official_vtd_match_by_county.csv`/`.json`, `official_vtd_geometry_repairs.json`, `official_vtd_changed_districts.json`, and `official_vtd_final_validation.json` for review and reconciliation details.

`Scripts/build_official_vtd_products.py` produces the eight compact election-date GeoJSON layers in `Data/historical_vtd/`, directly keyed historical contest slices in `Data/historical_precinct_contests/`, the official-feature-to-modern-district crosswalk, and an adjacent-cycle precinct-lineage file. The app uses these paired geometry/result products whenever a supported official contest is selected; it does not paint historical votes onto modern VTDs. Official feature names are embedded as `precinct_full_name`, so the separate VTD20 friendly-name table does not need to be rebuilt for these historical layers.

For older statewide contests, `Scripts/apply_official_vtd_direct_districts.py` assigns safely matched votes through the official VTD → NHGIS historical block → 2020 block → Census BEF chain. Unmatched and administrative residuals remain in their certified county and are allocated over that county's complete official block-population footprint; they are not forced onto the small subset of precinct labels that happened to match. Largest-remainder rounding preserves each county and statewide party total exactly. This corrects the 2012 Hamilton allocation: presidential HD-28 increases from 12,020 to 16,803 votes. The official/block-based allocation changes its margin from D+58.94 to D+30.03 rather than preserving the prior margin produced by the incomplete geography.

Run `Scripts/validate_official_vtd_products.py --data-root Data --block-dir Data` after rebuilding. It validates all historical GeoJSON and contest products, crosswalk weight sums, and the 2022/2026 congressional BEFs. CD-01 is exactly unchanged (24,386 identical blocks). CD-02 is nearly, but not literally, unchanged: Campbell County has a deliberate, population-balanced exchange in which 11 whole blocks (145 people) move from CD-03 to CD-02 and four whole blocks (145 people) move from CD-02 to CD-06. This is an enacted block assignment, not an overlay sliver, so the authoritative 2026 result retains the small difference. Results are recorded in `Data/reports/official_vtd_products_validation.json` and the direct rebuild reconciliation is in `official_vtd_direct_district_rebuild.json`.

For modern district aggregation, run `Scripts/build_tn_legislative_from_blocks.py` for House, Senate, 2022 Congress, and 2026 Congress after the VTD integration. It consumes the local 2016–2024 block-disaggregated election archives and assigns their blocks with the official Census BEFs `47_TN_SLDL22.txt`, `47_TN_SLDU22.txt`, `47_TN_CD118.txt`, and `CD120_47.txt`. Race columns and enacted TIGER geometry remain a documented fallback only when the applicable BEF is absent. Every modern run must join all 179,717 Tennessee blocks and reconcile party totals exactly. `BlockAssign_ST47_TN.zip` remains appropriate for the VTD bridge and pre-2022 plan assignments; its December 2020 congressional and legislative assignments are not substituted for the enacted 2022 plans.

## Precinct display names

`Data/crosswalks/tn_precinct_friendly_names_2020.json` supplies labels for the generic VTD20 precinct overlay. Official election-date layers use the Comptroller archive's own embedded precinct names. Verified church affiliations (PCA, PCUSA, EPC, OPC, ECO, or Evangel Presbytery) take precedence over older venue names in generic geometry, and the app cache-busts the lookup. Friendly names do not change VTD20 IDs, boundaries, or election-result joins.

## Recent Development Timeline

This project has been moving on two tracks at once: frontend/panel polish for the atlas UI, and deeper historical/data-pipeline work for Tennessee precinct and district results. The dated notes below pull together the recent repo history, including work that was previously undocumented in this README.

### 2026-03-04

- Established the initial Tennessee atlas data/build foundation:
  - precinct map data and build scripts
  - statewide contest manifests
  - district contest slices
  - centroid-ready precinct contest mapping
- Added county-fallback district allocation for statewide contest layers.
- Added the first statewide district slices and precinct-to-district mapping pipeline.
- Updated the Mapbox token configuration in `index.html`.

### 2026-03-20 to 2026-03-23

- Adopted the NC-style UI shell for the Tennessee atlas and applied Tennessee branding.
- Simplified district sourcing by removing older district-line toggles.
- Switched district allocation to shapefile-overlay joins and rebuilt district contests.
- Improved historical precinct code resolution and crosswalk split matching for legislative overlays.
- Reduced urban precinct smearing and improved unresolved-precinct recovery in district aggregation.
- Added creator credit/watermark metadata.
- Added the first shift-mode work to make trend movement easier to interpret.
- Simplified lead labels by removing explicit D/R plus-prefix styling in the index UI.

### 2026-03-28 to 2026-04-03

- Fixed 2024 state-senate allocations in Shelby County.
- Added Tennessee county trajectory and census-analysis sections.
- Brought the county analysis/editorial blocks closer to the NCMap structure and layout.
- Guarded trend rendering to avoid map-init failures.
- Added Tri-Cities CSA context to the county census insight flow.
- Elevated the county editorial panel and documented the broader panel update.
- Corrected Hamblen County archetype classification.

### 2026-04-08 to 2026-04-10

- Matched hover tier/flip chips and county-hover behavior more closely to NCMap.
- Added 2024 state-house results and increased district opacity for better readability.
- Added the Tennessee governor 2022 precinct CSV and results pipeline.
- Removed the old `VTD 2000` map view and added CVAP estimates.
- Added county vote-delta comparisons versus the previous cycle.
- Added the NCMap-style county population delta block.
- Fixed HD-41 `2022` (Windle vs Butler) handling and corrected district flip baselines.
- Refined county hover layout, click behavior, wording, and no-raw-vote presentation.
- Renamed the atlas and shifted UI accents to the Tennessee / UT palette.
- Updated README coverage for the NCMap-style county-hover/local-run workflow.

### 2026-04-13 to 2026-04-24

- Fixed Senate flip comparison-cycle logic.
- Improved precinct-to-`VTD20` matching and rebuilt slices.
- Reduced historical district leakage and hid older pre-2022 state-house contests where needed.
- Fixed `2024 PRCTSEQ -> VTD20` mapping and the precinct overlay join path.
- Preferred `2024 PRCTSEQ` mapping to reduce precinct collisions.
- Filled missing precinct rows across contests and improved the precinct no-row UI messaging.
- Fixed popup-title wrapping and a CSS parse error caused by a stray brace.
- Ported and completed a more polished NC-style mobile sheet/layout experience.
- Styled district boundaries more like DRA / SC map treatments.
- Added several district calibration adjustments, including HD-37, HD-50, HD-59, HD-74, HD-75, and HD-90.
- Improved shift-mode hover tooltips and added percent-sign formatting in shift hover copy.

### 2026-05-05 to 2026-05-18

- Improved precinct-matching accuracy and wired the Tennessee precinct-alias crosswalk.
- Fixed U.S. Senate flip-chip comparison-year chains and applied seat-year chains to trend timelines.
- Improved uncontested-race display so they can appear without misleading margins.
- Reclassified the HD-41 `2022` Windle vote as Democratic for atlas continuity while preserving the R+5.18 result.
- Added and wired older historical source imports:
  - `1998` governor county data
  - `2000`, `2002`, and `2006` election source CSVs
  - derived contest JSONs and manifest updates
- Extended the Senate timeline years and standardized the `1998` governor contest naming.
- Fixed Van Buren County key/value issues in the `1998` governor import.
- Documented the historical import / manifest / timeline changes.
- Refined VoteHub / hover formatting:
  - raw-vote styling
  - winner-line tone
  - shift-block formatting
  - uncontested labeling
  - flip/shift placement
- Aligned mobile tooltip behavior with the NC map.
- Matched town/county label halos and focus-opacity behavior more closely to NC styling.
- Fixed margin-bucket rounding drift near the `1%` threshold.

### 2026-05-23 to 2026-05-31

- Added confidence-tiered precinct crosswalk outputs and the manual-fix workflow.
- Switched precinct-resolution work over to DRA-derived Tennessee VTD/precinct geometry inputs.
- Updated the map sources to the DRA `v07` precinct geometry filenames.
- Refined the title badge, mobile layers sheet density, and tooltip button styling to better match other state-map treatments.
- Restored fuller mobile county-tooltip detail, including vote and population deltas.

### 2026-06-02 to 2026-06-04

- Added the population-change mode to the Tennessee precinct map and polished its hover colors/visuals.
- Promoted the population-growth hover line and removed redundant pop-change tooltip header copy.
- Added `1998` governor to the manifest where needed.
- Refined the broader Tennessee atlas theme and controls.
- Wired Tennessee data manifests, population loaders, and CVAP loaders into the atlas.
- Hid modeled contests from the selector and restored swing-o-meter controls.
- Added the first `2026` congressional aggregation path.
- Restored `2026` congressional district metadata.
- Updated `MAPBOX_TOKEN` handling with fallback/default behavior in `index.html`.

### 2026-06-05

- Polished the desktop population-change tooltip and aligned it with the NC map interaction style.
- Surfaced a clearer population-change summary in the desktop county experience.
- Fixed county demographics wording and simplified the dominance-label hierarchy.
- Made majority vs plurality distinctions explicit in county demographics labels and badges.

### 2026-06-06 to 2026-06-19

- Added logic to transfer unchanged districts to the 2026 district lines where appropriate.
- Updated search placeholders and example buttons.
- Corrected miscalculations to match Secretary of State PDF references.
- Refactored year-comparison logic for candidate trends.
- Refactored district title/number formatting helpers.

### 2026-06-21

- Fixed Tennessee legislative winner labels.
- Refined contest filtering behavior for legislative views:
  - limited the contest filter to the intended state-house context
  - restored Tennessee senate filtering behavior
  - tightened the legislative contest filter logic

### 2026-06-22

- Fixed 2026 congressional demographics asset selection.
- Extended TN-08 2026 calibration beyond the presidential line to other statewide contests.
- Updated focus values for district, state house, and state senate views.
- Fixed the precinct alias loader and added district CSV assets needed by the expanded district pipeline.
- Added Shelby/TN-08 review tooling:
  - `Scripts/export_tn08_shelby_review.py`
  - `Scripts/export_tn08_shelby_geometry_review.py`
  - `Scripts/export_shelby_cd589_transition_review.py`
  - supporting Shelby congressional transition reports
- Fixed Shelby `PRCTSEQ` mapping for the 2026 congressional line builder.
- Refined 2026 congressional fallback mapping and line aggregation.

### 2026-06-24 to 2026-06-25

- Extended 2026 congressional calibration across the statewide contest set:
  - TN-05 calibration
  - TN-08 calibration and follow-up revisions
  - TN-09 calibration across the 2026 set
- Improved district demographics hover-card presentation.

### 2026-06-27

- Revisited 2026 congressional calibration assumptions:
  - restored TN-08 benchmark calibration
  - restored TN-05 strength in the 2026 set
  - reverted an older over-expansion of TN-08 calibration

### 2026-07-01

- Moved Sequatchie County from the Middle Tennessee bucket to East Tennessee in the county archetype/regional logic.
- Fixed mojibake cleanup issues and refreshed cache-buster values.

### 2026-07-02

- Refreshed app build/cache IDs again for a new deploy cycle.
- Added uploaded data/assets that were later wired into the atlas build pipeline.

### 2026-07-04

- Cleaned up tooltip logic and bumped the frontend cache-buster/build IDs so UI changes load more reliably after deploys.

### 2026-07-10

- Added an official Census rebuild path for Tennessee `vtd00` and `vtd10` precinct geography:
  - `Scripts/fetch_tn_census_2000_vtds.py`
  - `Scripts/fetch_tn_census_2010_vtds.py`
  - rebuilt `tn_vtd00_to_vtd10_overlap.csv`, `tn_vtd10_to_vtd20_overlap.csv`, and `tn_vtd00_to_vtd20_overlap.csv`
- Expanded the precinct crosswalk override workflow:
  - source-side overrides via `override_src_vtdst`
  - direct destination fallbacks via `override_dst_vtd20` for reviewed `matched_no_transfer` cases
- Added source-tagged historical precinct crosswalk output support so multiple same-year source files can coexist.
- Improved `2020` precinct matching coverage with reviewed overrides for counties including Hamilton, Shelby, Weakley, Maury, Washington, Dyer, Blount, Loudon, and Montgomery.
- Updated confidence reporting so the report prefers the strongest available match for each `(year, county, precinct)` key when both generic and source-tagged crosswalk files exist.

### 2026-07-12

- Rebuilt the tracked `2014`, `2016`, and `2018` precinct-to-`VTD20` crosswalks with a larger reviewed override set covering urban and repeated low-confidence counties including Hamilton, Shelby, Washington, Hardin, Lauderdale, Loudon, Carroll, Blount, Monroe, Maury, Weakley, and Montgomery.
- Reduced tracked decade crosswalk low-confidence rows to:
  - `2014`: `8`
  - `2016`: `6`
  - `2018`: `2`
- Eliminated unmatched rows in those tracked decade crosswalk files while leaving non-geographic `PAPER BALLOTS` buckets as the remaining low-confidence cases instead of forcing fake geography.
- Added `Scripts/build_tn_precinct_friendly_names.js` and the generated `Data/crosswalks/tn_precinct_friendly_names_2020.json` lookup so the frontend can map official `VTD20` codes to cleaner display names.
- Updated the precinct hover/selected-panel labeling logic so precinct mode now prefers the friendly `NAMELSAD20` labels statewide, including Davidson and Shelby, instead of falling back to old code-style labels in those counties.
- Added `Scripts/apply_tn_weighted_vtd20_to_current_contests.js` to apply drawable, county-scaled `VTD20` weighted allocations to current-decade statewide precinct contests without touching district result JSONs.
- Added `Scripts/rebuild_tn_statewide_precinct_contests_vtd20.js` as a precinct-only rebuild entrypoint for statewide `Data/contests/*.json` layers; it preserves county and statewide vote totals, skips district JSONs, and only accepts county replacements that reduce zero-precinct coverage gaps.
- Added `Scripts/normalize_tn_precinct_csvs.js` and `Data/canonical_precinct_csvs/` so precinct rebuilds can use a consistent `county,precinct,office,district,party,candidate,votes` input shape while raw source exports, including 2024 `PRCTSEQ` fields, remain available for crosswalk tooling.
- Rebuilt `president_2020`, `us_senate_2020`, `governor_2022`, `president_2024`, and `us_senate_2024` precinct contest JSONs with Hamilton weighted allocation coverage while preserving prior statewide and county vote totals.
- Rebuilt historical statewide precinct contests from `2000` through `2018` through the same `VTD20` weighted-allocation path, reducing zero rows while preserving exact statewide vote totals for every rebuilt layer.
- Improved Hamilton rendered coverage from `33` zero precinct rows to `8` in the 2024 president and U.S. Senate layers, from `37` to `8` in the 2022 governor layer, and from `2` to `0` in the 2020 president and U.S. Senate layers.
- Added `Scripts/fill_tn_vtd20_gap_rows_from_prior.js` as a second-stage statewide precinct coverage pass:
  - first fills zero `VTD20` rows from the same `VTD20` polygon's prior complete statewide result
  - then fills remaining mapped zero rows from adjacent `VTD20` neighbors using the DRA adjacency graph
  - rescales each affected county back to the exact original DEM/REP/OTHER totals so statewide and county totals remain unchanged
  - records prior-fill and neighbor-fill counts in contest metadata so inferred rows are distinguishable from direct crosswalk allocations
- Extended that two-stage fill across statewide precinct contests from `2000` through `2024`, leaving district contest JSONs untouched.
- Added `Scripts/report_tn_precinct_coverage.js` plus generated `Data/reports/tn_precinct_coverage_report.json` and `.csv` so mapped zero rows, non-geographic zero buckets, inferred rows, and total-integrity checks are reproducible.
- Pruned zero-vote non-geographic placeholder rows such as `NG-ALL_COUNTY_PRECINCT` and `UNM-*` labels from precinct contest JSONs while preserving all nonzero vote buckets and exact statewide totals.
- Added `Scripts/patch_hamilton_2020_exact_vtd_names.js` after visual QA showed downtown Chattanooga and north Hamilton 2020 rows were spatially swapped by the weighted `VTD20` allocation. The patch uses exact Hamilton source precinct names against the official `NAMELSAD20` friendly-name lookup, updates `president_2020` and `us_senate_2020`, and preserves Hamilton DEM/REP/OTHER county totals.
- Removed the too-aggressive 2020 prior-year gap-fill targets from `Scripts/fill_tn_vtd20_gap_rows_from_prior.js`; the refreshed report leaves `60` mapped zero rows in each 2020 statewide contest rather than filling them with older-year proxies that can distort visible precinct geography.
- After the historical fill and Hamilton 2020 repair, `governor_2022`, `president_2024`, and `us_senate_2024` have full mapped coverage in Hamilton, Washington, Marion, Rutherford, Shelby, Davidson, and Knox; 2020 remains more conservative until safer county-level evidence is added.
- Refreshed the frontend cache-buster/build IDs again so the corrected Hamilton 2020 precinct identities and crosswalk-backed map updates load immediately after deploy.

### Historical Contest / Manifest Work

Recent historical-data expansion also added or rebuilt the following:

- New historical source CSVs:
  - `Data/19981103__tn__general__governor__county.csv`
  - `Data/20001107__tn__general__president__county.csv`
  - `Data/20001107__tn__general__president__precinct.csv`
  - `Data/20001107__tn__general__senate__precinct.csv`
  - `Data/20021105__tn__general__governor__precinct.csv`
  - `Data/20021105__tn__general__senate__precinct.csv`
  - `Data/20061107__tn__general__governor__precinct.csv`
- New or rebuilt contest JSON outputs:
  - `Data/contests/governor_1998.json`
  - `Data/contests/president_2000.json`
  - `Data/contests/us_senate_2000.json`
  - `Data/contests/us_senate_2002.json`
  - `Data/contests/governor_2002.json`
  - `Data/contests/governor_2006.json`
- District contest slices for the newly added years in:
  - `Data/district_contests/congressional_*`
  - `Data/district_contests/state_house_*`
  - `Data/district_contests/state_senate_*`
- Manifest and labeling fixes:
  - contest dropdown population now honors `major_party_contested`
  - noncompetitive council-of-state style contests can be filtered from selection lists
  - `Data/contests/manifest.json` and `Data/district_contests/manifest.json` were updated for the added historical files
  - `governor_1998_county.json` was standardized to `governor_1998.json`
- US Senate timeline expansion:
  - Seat A chain: `2000, 2006, 2012, 2018, 2024`
  - Seat B chain: `2002, 2008, 2014, 2020`
- 1998 Van Buren cleanup:
  - fixed the OCR county-key split
  - corrected county values
  - re-reconciled statewide totals to the official `STATE TOTAL` line

## County Hover (NCMap-style)

County hover tooltips are intentionally modeled after `NCMap.html`:

- **Hover (desktop):** shows a compact “quickline” + delta block; click the hover card itself to expand/pin the full card.
- **Click county (desktop):** selects/flies to the county but does **not** pin the hover card (matches NCMap).
- **Tap county (touch):** shows the county card and pins it (tap Close to dismiss).
- **No raw vote totals in the card body:** the result card is percent/margin-focused (raw vote *deltas* still appear in the delta block).

### Shift mode hover tooltips

When `Viz Mode = Shift`, hover tooltips prioritize the actual shift value (current signed margin minus prior-cycle signed margin):

- Headline: `Shift: R+X.XX% since YYYY` / `Shift: D+X.XX% since YYYY`
- Lines: current-year result + prior-year result + short interpretation (moved left/right / nearly unchanged), with `%` shown on margins
- If prior-cycle data is missing for that geography, the tooltip shows `No comparable prior result` instead of a misleading shift.

### Delta block

When available, the county delta block includes:

- **Population change (2020→2025)** plus optional **2020→2024** and **2024→2025** lines (U.S. Census County Population Estimates / CO-EST).
- **Vote deltas vs the previous available cycle → current** for the active contest (R delta, D delta, total vote gain).

### Tooltip + Demographics Polish

- The desktop county population-change hover now uses a more card-like, NCMap-style treatment so the headline change and the 2020→2025 context read more cleanly at a glance.
- Demographics labels now distinguish between **majority** and **plurality** based on the top share, with a separate mixed / near-tie label for close splits. The legend and hover badges now use different color accents so the distinction is visible at a glance.
- County demographics hover cards now surface the dominant group label directly, and the county share copy now correctly describes the data as county VAP race shares rather than total population.

## 2026 Congressional Notes

### 2026 U.S. Senate precinct returns

- The November 3, 2026 Senate precinct source is the Tennessee Secretary of State's `Results by Precinct Spreadsheet`, saved as `Data/20261103ResultsbyPrecinct.xlsx`. `Scripts/convert_2026_tn_senate_xlsx_to_csv.py` writes candidate-level OpenElections rows to `Data/20261103__tn__general__senate__precinct.csv` and keeps the state's precinct sequence IDs in `Data/crosswalks/tn_2026_senate_precinct_prctseq.csv` for geographic matching.
- `Data/contests/us_senate_2026.json` now uses official precinct returns. The governor 2026 layer remains the separate unofficial county result until the General Assembly certifies it in January 2027.
- District slices for 2022 lines are in `Data/district_contests/`; the 2026 congressional lines slice is in `Data/district_contests_2026/`. Import totals and crosswalk coverage are recorded in `Data/reports/tn_2026_senate_precinct_import.json`.
- Shelby’s 2026 precincts use a reviewed precinct-to-VTD and state Senate district crosswalk from the 2024 RDH block results. It reproduces the 2024 SD31 district totals and corrects the 2026 SD31 aggregation.
- The 2026 U.S. Senate state House aggregation uses matching 2024 precinct sequences, names, and Tennessee House ballot rows in 13 urban counties: Blount, Davidson, Hamilton, Knox, Maury, Montgomery, Rutherford, Shelby, Sullivan, Sumner, Washington, Williamson, and Wilson. Changed precincts use the geographic crosswalk; all 99 House districts reconcile to the statewide Senate totals.

- 2026 congressional statewide slices live in `Data/district_contests_2026/`.
- Districts `1` and `2` intentionally keep their transferred unaffected legacy U.S. House line data, while other 2026 congressional statewide contests are rebuilt against `Data/tl_2026_47_cd2026.geojson`.
- The 2026 congressional builder is `Scripts/build_tn_congressional_2026_district_contests.py`.
- A Shelby-specific `PRCTSEQ` wiring fix now ensures 2024 rows resolve against the real 2026 congressional precinct overlay instead of falling into county fallback buckets.
- For targeted review work on the remaining TN-08 gap, export a Shelby-only audit CSV with:

```powershell
py Scripts/export_tn08_shelby_review.py
```

That writes:

- `Data/reports/tn08_shelby_review_2024_president.csv`

For a geometry-focused follow-up that tags each Shelby precinct as `core_tn08`, `boundary_split`, or `sliver_only`, run:

```powershell
py Scripts/export_tn08_shelby_geometry_review.py
```

That writes:

- `Data/reports/tn08_shelby_geometry_review_2024_president.csv`

## What Was Upgraded

The county-detail experience was upgraded to a story-first, election-desk standard with stronger hierarchy, clearer context, and better scanability.

### 1) Stronger Top Summary (Dominant Takeaway)
- Introduced a primary "At a Glance" summary block for selected counties.
- Prioritized:
  - who won
  - by how much
  - the county's main political identity
- Tuned spacing and visual weight so supporting details do not compete with the headline takeaway.

### 2) "Why It Votes This Way" Editorial Block
- Added a dedicated explanatory section directly under the top summary.
- Uses concise analyst-style language (headline + short supporting lines).
- Connects:
  - election trend
  - Tennessee regional geography
  - growth/demographic signals when available

### 3) Tennessee County Archetype System
- Added dynamic county archetype classification logic in the trend panel pipeline.
- Archetypes are Tennessee-specific and human-readable, including patterns such as:
  - Nashville suburban battleground
  - Fast-growing Middle Tennessee exurb
  - Memphis-area Democratic base
  - Appalachian Republican stronghold
  - College-influenced county
  - Small metro swing county
  - Long-term Republican trend county
- Archetype output is used as narrative context, not just a badge.

### 4) Confidence Meter
- Added a "Confidence" meter with Low / Medium / High output.
- Confidence is derived from:
  - margin size
  - consistency across cycles
  - volatility
- Display is intentionally subtle and integrated with the county summary card.

### 5) "Compared with Tennessee" Context Line
- Added a statewide benchmark comparison so county results are instantly interpretable in state context.
- Example style:
  - "This county is X points more Republican than Tennessee overall."
  - "This county voted X points to the left of the statewide result."

### 6) Reduced Cognitive Load with Progressive Disclosure
- Moved deeper supporting detail behind a collapsible section:
  - trajectory snapshot
  - census checks/insights
  - cycle-by-cycle history
- Keeps first-read county interpretation fast while preserving depth for power users.

### 7) Hover Tooltip Chips (Winner / Rating / Flip)
- Hover tooltips now include a competitiveness “rating” (tier) chip alongside the winner chip.
- Flip badges now appear after the rating chip (matching the ordering/placement used in `NCMap.html`).
- Applied across hover tooltips for counties, districts, and precincts in `index.html`.

## Hierarchy and Story Flow

County panel now reads in this order:
1. County name + result
2. Dominant summary ("At a Glance")
3. Why it votes this way
4. Confidence + statewide comparison + key supporting context
5. Deeper detail (collapsible)

This structure is designed so a user can understand the county in a few seconds.

## Truncation and Overflow Hardening

Additional CSS refinements were added to prevent clipped text and over-compressed labels across desktop and mobile:

- Trend header and caption now wrap safely rather than ellipsizing critical context.
- County headline, archetype, support values, and watch text now allow robust wrapping.
- Trend chips/badges no longer force hard one-line clipping in constrained widths.
- Legacy county-story panel styles were also hardened to keep both render paths safe.

These updates improve readability for long county narratives, long contest labels, and narrow viewport edge cases.

## Mobile UI Port (NCMap-style)

The Tennessee atlas now includes a substantially more complete phone/tablet interaction model ported from the NC map:

- **Bottom dock + sheets:** mobile uses docked `Search`, `Layers`, and `Legend` buttons that open draggable bottom sheets instead of stacking floating panels over the map.
- **Smarter overlay choreography:** opening a mobile sheet tucks away hover UI, dims or collapses competing overlays, and restores the vote counter when the sheet closes.
- **Small-screen layout polish:** the contest toolbar, search hint chips, vote breakdown panel, and trend/census cards now reflow more cleanly on narrow screens.
- **Height-aware positioning:** mobile overlay offsets now track dock height and vote-counter height so stacked panels avoid collisions more reliably.
- **Selection persistence across contest changes:** when a county, precinct, district, or region is pinned, changing contests now refreshes that same selected geography automatically instead of leaving the panel on stale results.

This work lives primarily in `index.html` and keeps the Tennessee mobile experience aligned with the NC map interaction model.

## Key Implementation Areas (index.html)

- Editorial county render path and narrative block composition:
  - `renderFocusTrendSeries(...)`
- New county narrative helpers:
  - `tnCountyConfidenceFromAnnotated(...)`
  - `tnCountyArchetypeProfile(...)`
  - `getStatewideSignedMarginForContest(...)`
  - `tnCountyVsStateLine(...)`
  - `renderCountyConfidenceMeterHTML(...)`
- New/updated style groups:
  - `.focus-county-*`
  - `.focus-trend-*` wrapping safeguards
  - `.county-story-*` overflow safeguards
  - `.mobile-dock`, `.mobile-sheet-*`, and mobile-only focus card refinements

## Validation Summary

Live browser smoke validation (Playwright harness) confirmed:
- county selection path still works
- editorial county panel sections render:
  - At a Glance
  - Why It Votes This Way
  - Compared with Tennessee
  - Confidence
  - Deeper Detail
- precinct toggle interaction remains intact

## Known Runtime Notes

- A valid Mapbox token is required for full map-style load and map-click interaction in some environments.
- If Mapbox style fails (403), direct county rendering can still be validated via app functions/data path.
- Local 404s indicate missing optional assets in the current runtime environment, not a structural break in the county-panel upgrade itself.

## Project Structure

- `index.html`: single-file app UI, logic, and styling
- `Data/`: contests, geometry, demographics, and support datasets
- `Scripts/`: local data-prep utilities

## District Calibration Notes

Some district-level statewide results are intentionally calibrated after the base allocation pass.

- Manual district overrides live in `Data/district_contests/calibration_overrides.json`.
- Rebuild district outputs with `Scripts/build_tn_contests.py` after changing allocation logic or adding overrides.
- Generated district slices are written to `Data/district_contests/`, with the file list tracked in `Data/district_contests/manifest.json`.
- External district-stat reference files can be used as calibration targets when generated district margins are directionally or numerically off.

### HD-30 guardrail

There is a lightweight validation script for the current Tennessee House District 30 assumption set:

```powershell
.\.venv\Scripts\python.exe Scripts\validate_hd30_safe_r.py
```

Current rule:
- district `30` should be Republican for `state_house` statewide contests in `president`, `governor`, and `us_senate`
- except `us_senate 2006`, which is allowed to remain non-Republican

## Improving VTD (Precinct) Matches

Statewide precinct-level results are keyed to the 2020 precinct geometry IDs (6-digit `VTD`/`VTDST20` codes).

- Rebuild contest slices with `Scripts/build_tn_contests.py` after changing crosswalk logic or overrides.
- If a specific precinct label won’t resolve cleanly, add a one-off mapping in `LEGACY_PRECINCT_VTD20_OVERRIDES` in `Scripts/build_tn_contests.py`.
- If a specific **2024 PRCTSEQ** value won’t map to a valid `VTDST20` (which can break older-year precinct joins too), add a manual mapping row in `Data/crosswalks/tn_prctseq_to_vtd20_overrides.csv` and rebuild.
- If the issue is a recurring name variant across years, update the crosswalk inputs in `Data/crosswalks/` (notably `tn_precinct_to_2024.csv` and `tn_precinct_aliases.csv`) and rebuild.

### Official Census VTD rebuild path

The repo now supports rebuilding Tennessee's historical VTD overlap chain from official Census county-level VTD files.

- `Scripts/fetch_tn_census_2000_vtds.py` downloads and merges Tennessee county `vtd00` ZIPs into a statewide working GeoJSON.
- `Scripts/fetch_tn_census_2010_vtds.py` downloads and merges Tennessee county `vtd10` ZIPs into a statewide working GeoJSON.
- `Scripts/export_tn_vtd2010_geojson.py` materializes `Data/tn_vtd_2010.geojson` from the available Census VTD10 source and preserves `NAME10`/`NAMELSAD10`.
- `Scripts/export_tn_vtd2020_geojson.py` materializes `Data/tn_vtd_2020.geojson` as the durable VTD20 source used by crosswalk builders. It prefers `tl_2020_47_vtd20.zip` when present, otherwise falls back to the DRA VTD20 geometry and enriches `NAME20`/`NAMELSAD20` from `tn_precinct_friendly_names_2020.json`.
- `Scripts/build_tn_vtd_overlap_crosswalks.py` rebuilds:
  - `Data/crosswalks/tn_vtd00_to_vtd10_overlap.csv`
  - `Data/crosswalks/tn_vtd10_to_vtd20_overlap.csv`
  - `Data/crosswalks/tn_vtd00_to_vtd20_overlap.csv`
- `Scripts/build_tn_vtd_full_block_chain_crosswalks.py` builds the **primary** geography bridge (preferred for frontend transfers):
  - `VTD00 → tabblock00 → NHGIS 00→10 → tabblock10 → VTD10 → tabblock10 → NHGIS 10→20 → tabblock20 → VTD20`
  - Hop artifacts under `Data/crosswalks/block_chain/`
  - Combined: `tn_vtd00_to_vtd10_block_chain.csv`, `tn_vtd10_to_vtd20_block_chain.csv`, `tn_vtd00_to_vtd20_block_chain.csv`
- `Scripts/build_tn_vtd_block_fallback_crosswalks.py` builds a **collapsed** legacy shortcut (skips the explicit VTD10 hop):
  - `Data/crosswalks/tn_vtd00_to_vtd20_block_fallback.csv`
  - `Data/crosswalks/tn_vtd10_to_vtd20_block_fallback.csv`

### Frontend precinct block-chain run order

Use this sequence after changing vintage matching, NHGIS bridges, or official VTD20 geometry:

```powershell
# 1) Full VTD geography chain (once, or when tabblock/NHGIS/VTD inputs change)
python Scripts/build_tn_vtd_full_block_chain_crosswalks.py

# 2) Historical precinct → vintage VTD attachment (≤2018: vintage catalogs only)
python Scripts/build_dra_style_block_crosswalks.py --source-csv Data/20001107__tn__general__president__precinct.csv --year 2000 --no-source-tag
# ...repeat for other years; modern 2020+ uses official VTDST20 PRCTSEQ bridge

# 3) Precinct → official VTD20 weights for the map
python Scripts/build_tn_block_chain_frontend_crosswalks.py

# 4) Apply onto statewide contest JSONs (not district contests)
node Scripts/apply_tn_block_chain_contests_to_dra_v07.js --force

# 5) Verify join coverage vs Census VTD20
python Scripts/report_phase4_vtd20_join_coverage.py
```

Matching rules of thumb:

- **≤2019:** match source precincts only to VTD00/VTD10 catalogs; transfer via the full block chain. Do not merge the 2024 precinct catalog into historical `src` matching.
- **2020+:** map SOE `PRCTSEQ` onto official Census `VTDST20` (overrides → PRCTSEQ bridge → name/code → identity only if the code exists on `tn_vtd_2020.geojson`). Never invent padded fake codes like Bedford `000001`.
- Frontend destination universe is always `Data/tn_vtd_2020.geojson`. Contest join keys are `COUNTY - {VTDST20}`.

`Scripts/build_tn_block_chain_frontend_crosswalks.py` prefers full block-chain transfers, then overlap, then collapsed fallback. Apply with `node Scripts/apply_tn_block_chain_contests_to_dra_v07.js` (optional `--force`). This path does not modify district contest JSONs.

The durable vintage VTD sources are `Data/tn_vtd_2000.geojson`, `Data/tn_vtd_2010.geojson`, and `Data/tn_vtd_2020.geojson`. VTD crosswalk CSVs keep `src_name`/`dst_name` and vintage labels `name00`/`name10`/`name20` where applicable.

### District carryover crosswalks

`Scripts/build_tn_district_carryover_crosswalks.py` rebuilds precinct-to-district carryover CSVs used by district line toggles and cross-scope mapping. Congressional has distinct `2022` and `2026` outputs. Legislative districts use the unchanged 2022 SLDL/SLDU geometries, so the frontend does not expose or load a separate 2024 legislative line mode.
Those frontend-facing carryover CSVs preserve the existing join columns and add `vtd_name20` plus `name20` so UI/debug tooling can show readable 2020 precinct/VTD names without losing stable precinct IDs.
Reviewed split overrides live in `Data/crosswalks/tn_district_split_overrides.csv`. When a `(scope, lines_year, precinct_key)` appears there, those district weights fully replace the geometric area weights for that precinct. `Scripts/seed_tn_district_split_overrides_from_geometry_review.py` can seed an initial batch by dropping `<1%` sliver pieces from the GeoPandas review and renormalizing the remaining weights. `Scripts/seed_tn_district_split_overrides_from_block_cvap.py` reweights high-priority real secondary splits by assigning BlockAssign 2020 blocks (via block internal points) to districts and using `CVAP_TOT24` shares, then drops residual `<1%` CVAP pieces and renormalizes; it writes `Data/reports/district_crosswalk_comparison/district_split_cvap_weight_comparison.csv` for area-vs-CVAP review.

`Scripts/audit_tn_district_crosswalk_vote_accuracy.py` reallocates precinct contest votes through those crosswalks and compares the totals with the app's current district contest outputs. It refreshes comparison diagnostics under `Data/reports/district_crosswalk_comparison/`, including `district_crosswalk_vote_accuracy_summary.csv`, `district_crosswalk_vote_accuracy_worst_deltas.csv`, `district_split_review_queue.csv`, and the split-precinct exposure reports `district_crosswalk_split_vote_exposure.csv`, `district_crosswalk_split_cvap_exposure.csv`, and `district_crosswalk_split_vote_exposure_summary.csv`. The split reports join `Data/tn_cvap_by_precinct_2020.json` so high-impact splits can be reviewed by both contest-vote exposure and CVAP exposure. The current precinct CVAP artifact is derived from a 2020-block CVAP allocation plus 2020 BlockAssign; the official Census CVAP special tabulation is a useful source for county/district/block-group checks but does not ship native block-level precinct assignments.

`Scripts/build_tn_legislative_from_blocks.py` aggregates RDH/VEST statewide elections disaggregated to 2020 Census blocks into the enacted 2022 House, Senate, and congressional plans, plus the separate 2026 congressional plan. It deliberately does not use `BlockAssign_ST47_TN.zip` for post-redistricting districts because that archive is dated December 2020 and represents the prior plans. Current 2022-plan assignments come from explicit `GSL##`, `GSU##`, and `GCON##` race columns in the 2022 and 2024 block files; zero-vote blocks use representative-point containment in the applicable enacted geometry. The 2026 congressional build uses the official Census Bureau 120th Congress block equivalency file, `Data/CD120_47.txt`, and preserves the transferred direct results for unchanged districts 1 and 2. Party totals are finally reconciled by largest remainder to the certified statewide contest totals. Direct district/precinct tabulations remain preferable where available, including the published 2024 House files.

`Scripts/export_tn_district_split_geometry_review.py` uses GeoPandas to overlay the top review-queue precincts against current district lines. It writes map packs under `Data/reports/district_crosswalk_comparison/split_geometry_review/` with per-split GeoJSONs (`precinct.geojson`, `districts.geojson`, `intersection_pieces.geojson`), plus `split_geometry_review_summary.csv` and `split_geometry_review_pieces.csv`. Each row gets a suggested action such as `manual_split_review`, `consider_dominant_only`, or `keep_area_weights`.

`Scripts/export_tn_cvap_override_comparison_bundle.py` writes a side-by-side comparison pack to `Data/reports/district_crosswalk_comparison/cvap_override_outputs/` with candidate (CVAP-override) carryovers, area-weighted rebuilds, a live `district_contests_2026` snapshot, and 2026 Congress weight/totals diffs.

### Source-tagged historical precinct crosswalks

Historical Tennessee precinct source files can now coexist for the same election year without clobbering each other.

- `Scripts/build_dra_style_block_crosswalks.py` supports `--source-tag`.
- `Scripts/batch_build_dra_style_crosswalks.py` derives that tag from the source filename.
- Output files can therefore coexist for years like `2000` and `2002`, for example:
  - `tn_precinct_to_vtd20_blockweighted_2000__20001107_tn_general_president_precinct.csv`
  - `tn_precinct_to_vtd20_blockweighted_2000__20001107_tn_general_senate_precinct.csv`

### Manual override and confidence-report flow

Reviewed hard cases now live in `Data/crosswalks/tn_crosswalk_manual_overrides.csv`.

- `override_src_vtdst` is used when a precinct label should resolve to a specific source-side VTD.
- `override_dst_vtd20` can now be used as a direct fallback for reviewed `matched_no_transfer` cases where the source-side match is known but the transfer row is missing.
- `Scripts/export_crosswalk_confidence_reports.py` now prefers the strongest available match per `(year, county, precinct)` key when both generic and source-tagged outputs exist.
- The same exporter refreshes `tn_crosswalk_manual_fix_queue.csv` and `tn_crosswalk_manual_fix_queue_summary.csv` from the current low-confidence outputs, so stale reviewed or newly promoted high-confidence rows drop out of the review queue.

This is the workflow behind the current `2020` improvement pass, including the Hamilton, Shelby, Weakley, Maury, Washington, and Dyer cleanup work.

## Local Run

From the project root:

```powershell
node .\.tmp_local_server.js
```

Then open:

`http://127.0.0.1:8000/index.html`

If you update and don’t see changes, hard refresh (`Ctrl+F5`) to bypass cached `index.html` / CSV loads.

The app also includes a manual static-data cache buster in `index.html`:

- `DATA_CACHE_BUSTER`
- `APP_BUILD_ID`

Bump those when you want phones or stubborn browsers to fetch fresh JSON / CSV / GeoJSON files immediately after a push.

## CVAP data attribution

Citizen Voting Age Population (CVAP) totals use the U.S. Census Bureau's 2020-2024 American Community Survey five-year CVAP Special Tabulation. Precinct and legacy-boundary aggregates use the Redistricting Data Hub's **2024 CVAP Data Disaggregated to 2020 Census Blocks**.

- Census source: https://www.census.gov/programs-surveys/decennial-census/about/voting-rights/cvap/2020-2024-CVAP.html
- Block-level source and processing: https://redistrictingdatahub.org/

Credit: **U.S. Census Bureau; Redistricting Data Hub.**

## Legend layout (September 2026)

The map key now uses the same expandable, scrollable category-row layout as Margin Categories for Winners, Flips, Shift, and Demographics. Each row pairs a named category with its map color and a short range or interpretation. Population Change uses the same layout where that mode is available.

Shift retains its 15-step diverging spectrum and separates Democratic and Republican movement at 0.5, 1, 5, 10, 15, 20, and 25 percentage points. Movement below 0.5 points is near-white; the 25-point-and-higher category is named **Extreme**. The blue/orange colorblind palette follows the same directional bins.

## Change history

See [CHANGELOG.md](CHANGELOG.md) for dated interface and data updates.
