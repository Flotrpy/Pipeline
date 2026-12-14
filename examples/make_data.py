"""Write a day-1 export and a day-2 export (0.1% of rows changed) as CSV."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from logistics import make_shipments, mutate  # noqa: E402

out = Path(sys.argv[1] if len(sys.argv) > 1 else "data")
out.mkdir(parents=True, exist_ok=True)
n = int(sys.argv[2]) if len(sys.argv) > 2 else 200_000
day1 = make_shipments(n)
day2 = mutate(day1, 0.001, seed=1)
day1.to_csv(out / "day1.csv", index=False)
day2.to_csv(out / "day2.csv", index=False)
print(f"wrote {out}/day1.csv ({len(day1)} rows) and {out}/day2.csv ({len(day2)} rows)")
