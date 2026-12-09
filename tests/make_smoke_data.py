"""Write a small synthetic MSD export + plate map for smoke-testing a built app.

No real data: signals come from a made-up 4PL curve with deterministic noise.

    python tests/make_smoke_data.py <output_dir>
"""
import csv
import os
import sys

A, B, C, D = 100.0, 1.2, 2000.0, 2.0e6      # min, slope, EC50, max


def signal(conc):
    return D + (A - D) / (1 + (conc / C) ** B)


def main(out_dir):
    os.makedirs(out_dir, exist_ok=True)
    here = os.path.dirname(os.path.abspath(__file__))
    with open(os.path.join(here, "..", "Assay_Plate_Map_Example.csv"), newline="") as f:
        plate_map = list(csv.reader(f))
    with open(os.path.join(out_dir, "smoke_platemap.csv"), "w", newline="") as f:
        csv.writer(f).writerows(plate_map)

    rows = "ABCDEFGH"
    grid = []
    for r in range(8):
        line = []
        for c in range(12):
            cell = plate_map[r + 1][c + 1] if c + 1 < len(plate_map[r + 1]) else ""
            wiggle = 1.0 + 0.015 * (((r * 12 + c) * 7919) % 11 - 5) / 5   # +/-1.5 %, deterministic
            try:
                v = signal(float(cell)) * wiggle                      # calibrator
            except ValueError:
                if cell == "Buffer Only":
                    v = 95 * wiggle                                   # blank
                elif cell:
                    v = signal({"HQC": 40000, "MQC": 8000, "LQC": 1500}.get(cell, 3000)) * wiggle
                else:
                    v = 90                                            # empty well
            line.append(int(round(v)))
        grid.append(line)

    head = [
        "Digital_Signature:synthetic-smoke-test",
        "FileName :\tsmoke_msd.txt",
        "Run Name  :\tSynthetic smoke test",
        "Stack ID :\t0.1",
        "Plate #  :\t1",
        "Barcode1 :\t<SMOKE0001>",
        "Barcode2 :\t<>",
        "Barcode3 :\t<>",
        "Type     :\t96 Small Spot",
        "Wells Per Row :\t12",
        "Wells Per Col :\t8",
        "Spots Per Well:\t1",
        "Det Param:\tStandard",
        "Creation :\t01/01/2026\t10:00:00 EST",
        "Read Time:\t01/01/2026\t10:01:00 EST",
        "Version  :\tMMPR 2.1.3",
        "",
        "User     :\tsmoke",
        "Comments :\t",
        "",
        "Serial # :\t0",
        "Model    :\tQuickPlex",
        "",
        "Orient   :\tNormal",
        "Assays   :\t",
        "Visible Spots:\t1",
        "",
        "==========Data" + "=" * 100,
        "  \t" + "\t".join(f"{i + 1:<10}" for i in range(12)),
    ]
    body = [f"{rows[r]} \t" + "\t".join(f"{v:>10}  " for v in grid[r]).rstrip() for r in range(8)]
    with open(os.path.join(out_dir, "smoke_msd.txt"), "w") as f:
        f.write("\n".join(head + body) + "\n\n")
    print("wrote", os.path.join(out_dir, "smoke_msd.txt"))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "smoke")
