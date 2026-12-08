---
name: bca-to-app-csv
description: Convert a SoftMax Pro BCA total-protein quantification export (.xls, usually UTF-16 tab-delimited) into the CSV format msd_4pl_analysis.py reads via --total-protein (External Animal Number, Tissue Type, Sample Number, Total Protein Result). Use whenever the user shares a BCA/total-protein export and wants a CSV "for the app" / "app-friendly" / "as done previously".
---

# BCA export → app-readable total-protein CSV

Converts a SoftMax Pro BCA quantification export into the CSV
`msd_4pl_analysis.py`'s `parse_total_protein_csv()` reads, matched
exactly to how the app itself will parse the corresponding MSD sample
names — not a best-guess reimplementation.

## Core principle: never reimplement the app's name parsing

Always import the *live* `msd_4pl_analysis.py` and call its own
`_extract_animal_tissue()` and `_extract_replicate_index()` on every
sample name, rather than writing fresh regex. This is the only way the
CSV is guaranteed to key-match what the app derives from the real MSD
plate map at analysis time.

```python
import importlib.util
spec = importlib.util.spec_from_file_location("msd", "msd_4pl_analysis.py")
msd = importlib.util.module_from_spec(spec)
spec.loader.exec_module(msd)
msd._ensure_deps()   # only needed before calling parse_total_protein_csv

animal, tissue = msd._extract_animal_tissue(sample_name)
rep_idx = msd._extract_replicate_index(sample_name)
```

## Step 1 — Read the raw export

BCA `.xls` files from SoftMax Pro are usually UTF-16LE tab-delimited
text, not real Excel binary/XML. Detect with `file <path>`, then:

```bash
iconv -f UTF-16LE -t UTF-8 "export.xls" > /path/to/scratch/bca.txt
```

If `file` reports `Microsoft Excel 2007+`, it's a genuine `.xlsx` —
read it with `openpyxl` (`data_only=True`) instead; the internal
structure (`Group: Unknowns` blocks, same columns) is identical.

## Step 2 — Locate the `Group: Unknowns` block(s)

The file may contain **multiple** `Group: Unknowns` sections (one per
physical BCA plate). Parse each between `Group: Unknowns` and the next
`~End`. The header row varies in column count — always resolve columns
by **name**, not fixed index:

```
Sample | Wells | Value | R | Result | Dilution Factor | MeanResult | CV | [Sample ID] | [Plate]
```

Use **`MeanResult`** as the total-protein value — it already has the
Dilution Factor multiplied in. Don't reapply the dilution factor.

Two export shapes seen so far:

- **Sample ID embedded** (has a `Sample ID` column) — use it directly
  as the sample name.
- **No Sample ID column, only a numeric row index + Well** — the
  sample identity must be joined from a **separate plate-layout CSV**
  the user provides alongside the export (see Step 3).

## Step 3 — If no embedded Sample ID: build a well→sample-name map

The companion plate-layout CSV is typically laid out per plate as: a
header row where column 0 is a label (often `Plate N: <tissue>`, which
**doubles as the column-header row** — its own cols 1-12 already hold
the well-column numbers, there is no separate "1,2,3..." row before
it — verify by printing the first few raw rows before assuming an
extra header row exists); then one row per plate row-letter, with a
few cells holding the standard-curve dilution series (duplicated) and
the rest holding sample names. **May contain multiple plate sections**
concatenated in one file, each starting with its own `Plate N: ...`
label row and ending at a blank row or the next `Plate N:` row.

**Do not assume standards are always the first N columns, and do not
trust section-header text labels** — both have been wrong in real
files seen so far:
- `BCA-Assay-Table-Sample-Set-Up-Plate-1.csv` (first version): header
  text only labelled the first 4 columns correctly, then drifted into
  stray letters (`F,G,H,I,J,K,...`) — text labels are not reliable.
- `BCA-Assay-Table-Sample-Set-Up-Plate-1 (3).csv` (multi-plate
  version): standards were the **last** 2 columns, not the first —
  column *position* is not reliable either.

Instead, detect by **value shape**: a cell is a sample if it's
non-empty, not a bare number (a standard-curve concentration), and not
`PBS` (the zero/blank standard). This is robust regardless of where
standards happen to sit:

```python
def is_sample_value(v):
    v = v.strip()
    if not v or v.upper() == 'PBS':
        return False
    try:
        float(v); return False    # bare number = standard concentration
    except ValueError:
        return True

sections = []   # [(label, well_map), ...] — supports multi-plate files
i = 0
while i < len(rows):
    row = rows[i]
    if row and row[0].strip().startswith('Plate '):
        label = row[0].strip()
        col_header = row                 # this row IS the header (cols 1-12 = well numbers)
        well_map = {}
        j = i + 1                        # data starts on the very next row
        while j < len(rows) and rows[j] and rows[j][0].strip() and not rows[j][0].strip().startswith('Plate '):
            r = rows[j]
            row_letter = r[0].strip()
            for ci in range(1, len(r)):
                if is_sample_value(r[ci]):
                    well_map[f"{row_letter}{col_header[ci].strip()}"] = r[ci].strip()
            j += 1
        sections.append((label, well_map))
        i = j
    else:
        i += 1
```

Join each `Group: Unknowns` block's `Wells` column against the
**matching section's** well_map (zip plate blocks to sections in
file order) to recover each row's true sample name, then discard the
well/position — only the name matters from here on.

**When a file has multiple plate sections**, there's no explicit label
tying a `Plate1`/`Plate2`/... block in the `.txt`/`.xls` to a specific
`Plate N: <tissue>` section in the layout CSV — positional order is
assumed. Sanity-check this assumption: after joining, every plate
section should show the same clean pattern (same well count, same
unmatched/unparsed counts, unparsed wells landing at the *same*
position across every plate) — if one plate looks structurally
different from the rest (very different unmatched count, wrong
resolved-tissue sanity), the order assumption is probably wrong and
needs the user to confirm which `Plate N` block is which tissue.

## Step 4 — Derive animal / tissue / Sample Number per row

For each (sample_name, MeanResult):

```python
animal, tissue = msd._extract_animal_tissue(sample_name)
if animal is None:
    unparsed.append(sample_name)   # do NOT silently drop or guess — see Step 5
    continue
rep_idx = msd._extract_replicate_index(sample_name)
sample_num = (rep_idx + 1) if rep_idx is not None else 1
```

If **many rows share the same (animal, tissue) key** but
`rep_idx is None` for all of them (no explicit replicate suffix the
parser recognizes), the app falls back to *sequential consumption in
sorted-sample-name order* — fragile if the BCA row order and the
plate-map sorted-name order can drift (this broke once with a
`7502A` vs `7502` naming mismatch between two source files — see
git log `v1.6.1`/`v1.6.3` commit messages for the incident). Prefer a
parser fix that gives each row its own explicit Sample Number over
relying on positional consumption.

Some cells are deliberately blank/placeholder entries (e.g. a literal
`197---_r1` where an animal number would normally be) — these are
expected to fail `_extract_animal_tissue` and land in `unparsed`; that
is correct behavior, not a bug to chase. Confirm the *count* matches
what's structurally expected (e.g. one placeholder well per plate
section, consistently, not a scattered/unexplained set) before moving
on.

## Step 5 — When a sample name doesn't parse: propose a fix, don't guess

Every BCA file handled so far has surfaced a **new naming convention**
the parser didn't support yet (`_id_pat` rejecting trailing letters,
spinal level+side `C5-L`, reversed `study_tissue_animal_rep` order,
mixed hyphen+underscore `study-animal_tissue_r{rep}`). This is
expected, not a failure. When `_extract_animal_tissue`/
`_extract_replicate_index` return `None`/wrong values for real sample
names:

1. **Check the actual MSD plate map** (not just the BCA file) for the
   same naming — the fix must work for what the app will really parse
   at analysis time, and the two sources should match.
2. Design a **targeted, minimal** addition to the existing function —
   a new branch checked *before* the general rule, keyed on a specific
   segment-count/pattern (mirror the existing `1XQC`/`C5-L`/
   `study_tissue_animal_rep` branches as templates). Never rewrite the
   general logic.
3. **Check for collision risk** before discarding any prefix/token —
   e.g. animal numbers are not guaranteed unique across studies
   sharing one plate map (confirmed: `1001` exists in both `ATLAS189`
   and `ATLAS197` in the same run). When unsure, keep the
   disambiguating prefix rather than drop it.
4. Regression-test against **every** previously-supported format
   (see the test blocks in recent commits touching
   `_extract_animal_tissue`/`_extract_replicate_index` for the full
   list) plus the new case, before considering the fix done.
5. Ship it the same way as every other app change this session:
   bump `__version__`, commit with a clear message (state the bug,
   the fix, and the regression-test result), push, then
   `bash build_executable.sh` and
   `xattr -dr com.apple.quarantine dist/MSD_4PL_Analysis.app`.

## Step 6 — Write the CSV

```csv
External Animal Number,Tissue Type,Sample Number,Total Protein Result
```

One row per BCA well. No header variations — this is the exact schema
`parse_total_protein_csv()` requires (`Group Number` is optional and
not produced by BCA exports).

## Step 7 — Validate before handing it back

Never declare the conversion done on parse-success alone. Always:

1. **Parser round-trip**: `msd.parse_total_protein_csv(csv_path)` —
   confirm the expected number of `(animal, tissue)` keys, and spot
   check 2-3 specific samples resolve to the exact right value.
2. **Full end-to-end run**: call `msd.run_analysis(...)` with the real
   MSD `.txt` + plate map + the new CSV (monkeypatch
   `msd._open_file = lambda p: None` first to suppress auto-open).
3. **Exhaustive cross-check**: read the resulting `All Unknowns` sheet
   with `openpyxl`, and for every sample matching the BCA naming
   pattern, diff its `Total Protein` cell against the raw BCA
   `MeanResult` for that exact sample name. Report mismatch count —
   it must be **zero** before reporting success. This caught two real
   bugs already (the off-by-one standard-column boundary, and the
   `7502A`/`7502` cross-file naming mismatch) that a parser-only check
   would have missed.

Write validation scripts to the session scratchpad directory, not the
project folder.

## Output location

Write the CSV into the same folder as the source BCA file, named
descriptively (e.g. `<StudyPrefix>_TotalProtein_BCA_<Context>.csv`),
matching the naming style of prior conversions in this repo
(`ATLAS197_MSH3_TotalProtein_BCA_CPu.csv`,
`ATLAS197_MSH3_TotalProtein_BCA_CerebellumSC.csv`, etc.).
