"""
Demo helper for SCD2: writes ONE extra daily snapshot (the day after the latest one) for
merchants, couriers and customers, with a handful of deliberate changes.

Upload the three new CSVs into the Volume (landing/raw_data/<entity>/), re-run notebooks 01 and 02,
and you can watch old dimension rows get closed and new versions appear.

    python data_generator/generate_extra_snapshot.py --raw-dir ./raw_data

Deterministic: the same input always produces the same changes.
"""
import argparse
import csv
import datetime as dt
import glob
import os

# entity -> (key column, {column: function(old_value, index) -> new_value}, how many rows to change)
CHANGES = {
    "merchants": ("merchant_id", {
        "status": lambda v, i: "Suspended" if v == "Active" else "Active",
        "rating": lambda v, i: f"{min(5.0, float(v) + 0.3):.2f}" if float(v) < 4.5 else f"{float(v) - 0.4:.2f}",
    }, 8),
    "couriers": ("courier_id", {
        "status": lambda v, i: "Inactive" if v == "Active" else "Active",
    }, 5),
    "customers": ("customer_id", {
        "tier": lambda v, i: "Premium" if v != "Premium" else "Standard",
    }, 6),
}


def latest_snapshot(folder, entity):
    files = sorted(glob.glob(os.path.join(folder, f"{entity}_*.csv")))
    if not files:
        raise SystemExit(f"No {entity}_*.csv files in {folder}")
    return files[-1]


def make_next_snapshot(rows, key_col, changers, n_changes, next_date):
    """Return (new_rows, changed_keys). Changes the first n_changes rows, one column each (cycling)."""
    cols = list(changers)
    out, changed = [], []
    for idx, row in enumerate(rows):
        new = dict(row)
        new["snapshot_date"] = next_date.isoformat()
        if idx < n_changes:
            col = cols[idx % len(cols)]
            new[col] = changers[col](row[col], idx)
            changed.append((row[key_col], col, row[col], new[col]))
        out.append(new)
    return out, changed


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-dir", default="raw_data")
    args = ap.parse_args()

    for entity, (key_col, changers, n) in CHANGES.items():
        folder = os.path.join(args.raw_dir, entity)
        src = latest_snapshot(folder, entity)
        with open(src, newline="") as f:
            reader = csv.DictReader(f)
            fieldnames, rows = reader.fieldnames, list(reader)
        last_date = dt.date.fromisoformat(rows[0]["snapshot_date"])
        next_date = last_date + dt.timedelta(days=1)
        new_rows, changed = make_next_snapshot(rows, key_col, changers, n, next_date)
        dest = os.path.join(folder, f"{entity}_{next_date.isoformat()}.csv")
        with open(dest, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fieldnames)
            w.writeheader()
            w.writerows(new_rows)
        print(f"{dest}: {len(changed)} changes")
        for key, col, old, new in changed:
            print(f"   {key}: {col} {old} -> {new}")


if __name__ == "__main__":
    main()
