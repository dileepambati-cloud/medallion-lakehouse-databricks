"""
Writes synthetic pharmacy data into a landing zone, the way upstream
systems would drop it for the lakehouse to pick up:

    landing/
      rx_claims/2026-11-01/rx_claims_0001.json     # JSON lines, one file per drop
      rx_claims/2026-11-02/...
      ndc/ndc_reference.csv                         # drug reference (full file)
      pharmacies/pharmacies.csv                     # pharmacy directory (full file)

    python scripts/generate_landing.py                       # 3 days into ./landing
    python scripts/generate_landing.py --days 5 --out /dbfs/...

Random data only. Like a real feed it isn't perfect:
  - ~1% of lines are truncated / not valid JSON
  - some quantities arrive as text ("thirty")
  - from day 3 the source starts sending a new field, copay_amount (schema drift)
  - a few claims are reversals (negative quantity, status REVERSED)
"""
import argparse
import csv
import json
import random
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

DRUGS = [  # ndc, name, generic flag, unit cost
    ("00093-0058-01", "Lisinopril 10mg", True, 0.12),
    ("00378-0208-01", "Metformin 500mg", True, 0.09),
    ("00071-0155-23", "Atorvastatin 20mg", True, 0.21),
    ("00006-0749-54", "Sitagliptin 100mg", False, 17.40),
    ("00173-0682-20", "Fluticasone Inhaler", False, 3.85),
    ("59762-3304-01", "Sertraline 50mg", True, 0.15),
    ("00169-4060-13", "Semaglutide Pen", False, 236.00),
    ("00002-7510-01", "Insulin Lispro", False, 27.10),
    ("68180-0513-01", "Amlodipine 5mg", True, 0.08),
    ("00456-1203-01", "Levothyroxine 50mcg", True, 0.18),
]
STATES = ["IL", "TN", "TX", "OH", "IN", "WI"]
CHAINS = ["Walgreens", "CVS", "Jewel-Osco", "Kroger", "Independent"]
NUMBERS = {30: "thirty", 60: "sixty", 90: "ninety"}


def write_reference(out, rng):
    ndc_path = out / "ndc" / "ndc_reference.csv"
    ndc_path.parent.mkdir(parents=True, exist_ok=True)
    with open(ndc_path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["ndc", "drug_name", "is_generic", "unit_cost"])
        for ndc, name, generic, cost in DRUGS:
            w.writerow([ndc, name, generic, cost])

    ph_path = out / "pharmacies" / "pharmacies.csv"
    ph_path.parent.mkdir(parents=True, exist_ok=True)
    with open(ph_path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["pharmacy_id", "pharmacy_name", "chain", "state", "is_mail_order"])
        for i in range(1, 41):
            chain = rng.choice(CHAINS)
            w.writerow([f"PH{i:04d}", f"{chain} #{rng.randint(100, 9999)}", chain,
                        rng.choice(STATES), i > 37])


def rx_claim(rng, fill_day, with_copay):
    ndc, _, generic, cost = rng.choice(DRUGS)
    qty = rng.choice([30, 30, 30, 60, 90])
    status = rng.choices(["PAID", "REJECTED", "REVERSED"], weights=[88, 9, 3])[0]
    ingredient = round(qty * cost * rng.uniform(0.95, 1.10), 2)
    rec = {
        "claim_id": str(uuid.UUID(int=rng.getrandbits(128))),
        "member_id": f"M{rng.randint(1, 600):06d}",
        "pharmacy_id": f"PH{rng.randint(1, 40):04d}",
        "ndc": ndc,
        "fill_date": fill_day.isoformat(),
        "quantity": -qty if status == "REVERSED" else qty,
        "days_supply": qty,
        "ingredient_cost": ingredient if status != "REJECTED" else 0.0,
        "dispensing_fee": 1.75 if generic else 2.50,
        "claim_status": status,
        "submitted_at": datetime.combine(fill_day, datetime.min.time(), tzinfo=timezone.utc)
                        .replace(hour=rng.randint(8, 21), minute=rng.randint(0, 59)).isoformat(),
    }
    if with_copay:
        rec["copay_amount"] = 5.0 if generic else round(rng.uniform(15, 60), 2)
    if rng.random() < 0.02:
        rec["quantity"] = NUMBERS.get(abs(rec["quantity"]), "unknown")   # text instead of a number
    return rec


def write_day(out, rng, day_index, fill_day, files_per_day=2, rows_per_file=250):
    folder = out / "rx_claims" / fill_day.isoformat()
    folder.mkdir(parents=True, exist_ok=True)
    with_copay = day_index >= 2                     # day 3 onwards: new column
    written = []
    for n in range(1, files_per_day + 1):
        path = folder / f"rx_claims_{n:04d}.json"
        with open(path, "w") as f:
            for _ in range(rows_per_file):
                line = json.dumps(rx_claim(rng, fill_day, with_copay))
                if rng.random() < 0.01:
                    line = line[: rng.randint(10, len(line) - 5)]   # truncated record
                f.write(line + "\n")
        written.append(path)
    return written


def generate(out="landing", days=3, start=date(2026, 11, 1), seed=11, files_per_day=2, rows_per_file=250):
    out = Path(out)
    rng = random.Random(seed)
    write_reference(out, rng)
    files = []
    for i in range(days):
        files += write_day(out, rng, i, start + timedelta(days=i), files_per_day, rows_per_file)
    return files


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="landing")
    ap.add_argument("--days", type=int, default=3)
    ap.add_argument("--start", default="2026-11-01")
    ap.add_argument("--seed", type=int, default=11)
    args = ap.parse_args()
    files = generate(args.out, args.days, date.fromisoformat(args.start), args.seed)
    print(f"wrote {len(files)} claim files + reference data under {args.out}/")


if __name__ == "__main__":
    main()
