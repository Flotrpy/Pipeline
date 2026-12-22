"""Synthetic logistics data and a three-stage pipeline used by the demo,
tests and benchmarks. Stage classes are NOT declared: Cleave probes them."""
from __future__ import annotations

import re

import numpy as np
import pandas as pd

STREETS = ["Main St.", "main street", "BROAD ST", "Market St", "market street.", "Ferry  St", "ferry st"]
CITIES = ["Newark, NJ", "newark nj", "Jersey City, NJ", "JERSEY CITY NJ", "Edison, nj", "Trenton NJ"]
STATUSES = ["Delivered", " delivered", "DELIVERED ", "In Transit", "in transit", "Returned", "returned "]


def make_shipments(n: int, n_routes: int = 2000, seed: int = 0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    start = np.datetime64("2026-01-01T00:00")
    ship = start + rng.integers(0, 300 * 24 * 60, n).astype("timedelta64[m]")
    transit = rng.integers(6 * 60, 9 * 24 * 60, n).astype("timedelta64[m]")
    return pd.DataFrame({
        "shipment_id": np.arange(n, dtype=np.int64),
        "route": np.char.add("R", rng.integers(0, n_routes, n).astype(str)),
        "carrier": np.char.add("C", rng.integers(0, 20, n).astype(str)),
        "shipped_at": np.datetime_as_string(ship, unit="m"),
        "delivered_at": np.datetime_as_string(ship + transit, unit="m"),
        "weight_kg": np.round(rng.gamma(2.0, 40.0, n) - 3.0, 2),   # a few invalid (<= 0)
        "cost_usd": np.char.add("$", np.round(rng.gamma(3.0, 60.0, n), 2).astype(str)),
        "status": rng.choice(STATUSES, n),
        "dest": np.char.add(np.char.add(np.char.add("  ", rng.integers(1, 999, n).astype(str)), " "),
                            np.char.add(np.char.add(rng.choice(STREETS, n), ", "), rng.choice(CITIES, n))),
    })


def clean(df: pd.DataFrame) -> pd.DataFrame:
    """Row-local: parse text fields, drop invalid rows, derive columns."""
    out = df[df["weight_kg"] > 0].copy()
    out["status"] = out["status"].str.strip().str.lower()
    out["cost_usd"] = out["cost_usd"].str.lstrip("$").astype(float)
    shipped = pd.to_datetime(out["shipped_at"], format="%Y-%m-%dT%H:%M")
    delivered = pd.to_datetime(out["delivered_at"], format="%Y-%m-%dT%H:%M")
    out["transit_h"] = (delivered - shipped).dt.total_seconds() / 3600.0
    out["late"] = out["transit_h"] > 120.0
    out["cost_per_kg"] = out["cost_usd"] / out["weight_kg"]
    return out.drop(columns=["shipped_at", "delivered_at"])


_ABBREV = {"street": "st", "st": "st", "avenue": "ave", "ave": "ave"}
_WS = re.compile(r"\s+")
_CITY = re.compile(r"^(?P<city>[a-z ]+?),? (?P<state>[a-z]{2})$")


def normalize_address(raw: str) -> str:
    """Per-row Python cleanup, the kind of code that is common in real ETL."""
    parts = [p.strip() for p in _WS.sub(" ", raw.strip().lower()).split(",", 1)]
    street = parts[0].rstrip(".")
    words = street.split(" ")
    words[-1] = _ABBREV.get(words[-1].rstrip("."), words[-1])
    rest = parts[1] if len(parts) > 1 else ""
    if "," not in rest:
        bits = rest.rsplit(" ", 1)
        rest = ", ".join(bits) if len(bits) == 2 else rest
    city, _, state = rest.partition(",")
    m = _CITY.match(f"{city.strip()} {state.strip()}")
    city, state = (m.group("city"), m.group("state")) if m else (city.strip(), state.strip())
    return f"{' '.join(words).title()}, {city.title()}, {state.upper()}"


def clean_heavy(df: pd.DataFrame) -> pd.DataFrame:
    """Row-local: clean() plus per-row address normalization."""
    out = clean(df)
    out["dest"] = out["dest"].map(normalize_address)
    return out


def route_stats(df: pd.DataFrame) -> pd.DataFrame:
    """Key-local by route: one summary row per route."""
    g = df.groupby("route", sort=False)
    return pd.DataFrame({
        "shipments": g.size(),
        "total_cost": g["cost_usd"].sum(),
        "median_cost_per_kg": g["cost_per_kg"].median(),
        "late_rate": g["late"].mean(),
    }).reset_index()


def route_totals(df: pd.DataFrame) -> pd.DataFrame:
    """Per-route totals and averages. Unlike route_stats it has no median, so
    Cleave can find a merge operator (sum, and mean weighted by the count)."""
    g = df.groupby("route", sort=False)
    return pd.DataFrame({
        "shipments": g.size(),
        "total_cost": g["cost_usd"].sum(),
        "avg_cost_per_kg": g["cost_per_kg"].mean(),
        "late_shipments": g["late"].sum().astype("int64"),
        "total_weight": g["weight_kg"].sum(),
    }).reset_index()


def cost_share(df: pd.DataFrame) -> pd.DataFrame:
    """Global: each route's share of total cost and its rank."""
    out = df.copy()
    out["cost_share"] = out["total_cost"] / out["total_cost"].sum()
    out["cost_rank"] = out["total_cost"].rank(ascending=False, method="min").astype(int)
    return out


def mutate(df: pd.DataFrame, frac: float, seed: int, routes: list | None = None,
           append_only: bool = False) -> pd.DataFrame:
    """Simulate the next export: update, delete and insert about frac*n rows in total.

    If `routes` is given, all changes land on those routes (a localized re-export).
    If `append_only`, the export only gains frac*n new rows (a growing log).
    """
    rng = np.random.default_rng(seed)
    if append_only:
        k = max(1, int(round(frac * len(df))))
        new = df.iloc[rng.choice(len(df), k)].copy()
        new["shipment_id"] = np.arange(k) + int(df["shipment_id"].max()) + 1
        new["cost_usd"] = np.char.add("$", np.round(rng.gamma(3.0, 60.0, k), 2).astype(str))
        return pd.concat([df, new], ignore_index=True)
    out = df.copy()
    pool = np.flatnonzero(out["route"].isin(routes).to_numpy()) if routes else np.arange(len(out))
    k = max(1, int(round(frac * len(df) / 3)))
    k = min(k, len(pool) // 2)
    picked = rng.choice(pool, 2 * k, replace=False)
    upd, dele = picked[:k], picked[k:]
    new_cost = np.round(rng.gamma(3.0, 60.0, k), 2).astype(str)
    out.loc[upd, "cost_usd"] = np.char.add("$", new_cost)
    template = out.iloc[rng.choice(pool, k)].copy()
    template["shipment_id"] = np.arange(k) + int(out["shipment_id"].max()) + 1 + seed * 10_000_000
    out = out.drop(index=dele)
    return pd.concat([out, template], ignore_index=True)


# ---- v0.4: a dimension table and two-input (join) stages --------------------------

def make_routes(n_routes: int = 2000, seed: int = 0) -> pd.DataFrame:
    """Route dimension: one row per route with its region, distance and rate."""
    rng = np.random.default_rng(seed)
    r = np.arange(n_routes)
    return pd.DataFrame({
        "route": np.char.add("R", r.astype(str)),
        "region": np.char.add("G", (r // 50).astype(str)),
        "distance_km": np.round(rng.uniform(20, 2500, n_routes), 1),
        "rate_per_km": np.round(rng.uniform(0.4, 2.2, n_routes), 3),
    })


def change_rates(routes: pd.DataFrame, k: int, seed: int) -> pd.DataFrame:
    """A rate-card update: k routes get a new rate per km."""
    rng = np.random.default_rng(seed)
    out = routes.copy()
    idx = rng.choice(len(out), k, replace=False)
    out.loc[idx, "rate_per_km"] = np.round(rng.uniform(0.4, 2.2, k), 3)
    return out


def enrich(df: pd.DataFrame, routes: pd.DataFrame) -> pd.DataFrame:
    """Inner join with the route dimension, then an estimated cost per shipment."""
    out = df.merge(routes, on="route", how="inner")
    out["est_cost"] = (out["distance_km"] * out["rate_per_km"] * out["weight_kg"] / 1000).round(4)
    return out


def enrich_left(df: pd.DataFrame, routes: pd.DataFrame) -> pd.DataFrame:
    """The same as enrich, but a left join: shipments on unknown routes are kept."""
    out = df.merge(routes, on="route", how="left")
    out["est_cost"] = (out["distance_km"] * out["rate_per_km"] * out["weight_kg"] / 1000).round(4)
    return out


def region_totals(df: pd.DataFrame) -> pd.DataFrame:
    """Per-region totals of the enriched shipments (mergeable by sum)."""
    g = df.groupby("region", sort=False, dropna=False)
    return pd.DataFrame({"shipments": g.size(), "est_cost": g["est_cost"].sum(),
                         "weight_kg": g["weight_kg"].sum()}).reset_index()
