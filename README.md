# MSD 4PL Analysis

Analyze Meso Scale Discovery (MSD) ECL immunoassay plates: 4-parameter logistic (4PL) curve fits (1/y² weighting), unknown interpolation, LLOQ/ULOQ, replicate CVs, QC recovery, optional total-protein normalization, and an interactive HTML report plus an Excel workbook.

Input: the MSD instrument `.txt` export plus a plate-map CSV. Output: `.xlsx` results and a self-contained `.html` report.

## Get it running

### Option A: download the app (no Python needed)

Go to the [latest release](https://github.com/aomer92/msd-4pl-analysis/releases/latest) and download:

| Platform | File | Run |
|---|---|---|
| Windows | `MSD-4PL-Analysis-Windows.zip` | extract, run `MSD 4PL Analysis.exe` |
| macOS | `MSD-4PL-Analysis-macOS.zip` | extract, open `MSD 4PL Analysis.app` |

**macOS:** the app is not code-signed, so Gatekeeper may say it is damaged or from an unidentified developer. Right-click → Open, or run this once after extracting:

```bash
xattr -dr com.apple.quarantine "MSD 4PL Analysis.app"
```

**Windows:** SmartScreen may warn on first run ("More info" → "Run anyway").

### Option B: run from source (Python 3.9+)

```bash
git clone https://github.com/aomer92/msd-4pl-analysis.git
cd msd-4pl-analysis
python3 -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python3 msd_4pl_analysis.py --gui
```

The GUI needs `tkinter`. It ships with the python.org installers; on Homebrew Python run `brew install python-tk`, and on Debian/Ubuntu `sudo apt install python3-tk`.

### Option C: have Claude Code set it up

Open Claude Code in an empty folder and paste:

> Clone https://github.com/aomer92/msd-4pl-analysis, create a Python virtual environment, and install requirements.txt. Make sure tkinter is available. Launch the app with `python3 msd_4pl_analysis.py --gui` and confirm the window opens. Then read README.md and tell me how to run an analysis.

## Running an analysis

**GUI:** pick the MSD `.txt`, the plate-map CSV and an output `.xlsx`, set units and options, then Run. See [QUICKSTART.md](QUICKSTART.md) for the field-by-field guide (its install section is older; use the options above).

**Command line:**

```bash
python3 msd_4pl_analysis.py \
  --msd plate.txt \
  --platemap Plate_Map.csv \
  --output results.xlsx \
  --units ng/mL \
  --cv-threshold 25 \
  --lloq-method current
```

Add `--total-protein total_protein.csv` to normalize to total protein. Run `python3 msd_4pl_analysis.py --help` for every option.

### Plate-map CSV

A grid with row letters down the side and column numbers across the top. Cells hold a concentration for calibrators, a sample name for unknowns, `Blank` or `Buffer Only` for blanks, and are left empty for unused wells. See [Assay_Plate_Map_Example.csv](Assay_Plate_Map_Example.csv).

- Several plates in one file: stack the grids in 10-row blocks, one block per plate in read order.
- Separate curve groups: prefix the cell, for example `Diluent2: 3000`, `Diluent2: Buffer Only`.
- Sample names like `Mm5400-Hp-G1` are parsed into animal, tissue and group for the Sample Plots and total-protein matching.

## Total-protein CSV from a BCA export

Columns: `External Animal Number`, `Tissue Type`, `Sample Number`, `Total Protein Result`. If you have a SoftMax Pro BCA `.xls` export, the Claude Code skill in [`.claude/skills/bca-to-app-csv`](.claude/skills/bca-to-app-csv/SKILL.md) converts it using the app's own name parsing. It loads automatically when you open this repo in Claude Code; ask it to convert your BCA export for the app.

## Releases and updates

Pushing a `v*` tag builds the macOS and Windows apps in GitHub Actions and publishes them as a release. The app checks for newer releases and notifies you when one is available.
