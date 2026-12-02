"""Fetch real daily network telemetry from the CAIDA / Georgia Tech IODA API v2.

Queries BGP routing visibility, active /24 probing reachability, packet loss %,
and latency percentiles (min, p10, median, mean, p90, max) for 6 Indonesian
Telco ASNs plus the Indonesia country baseline (country/ID).
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import httpx

from ingest.catalog import OPERATOR_ASNS

IODA_BASE_URL = "https://api.ioda.inetintel.cc.gatech.edu/v2/signals/raw"
USER_AGENT = "nusantara-telco-pulse/0.1.0"

SCALAR_DATASOURCES = {"bgp", "ping-slash24", "merit-nt", "gtr", "gtr-norm"}
PROBE_LOSS_DATASOURCE = "ping-slash24-loss"
PROBE_LATENCY_DATASOURCE = "ping-slash24-latency"


def _fetch_json_with_retry(
    client: httpx.Client,
    url: str,
    max_attempts: int = 3,
    backoff_sec: float = 1.5,
) -> dict:
    """Perform GET with simple exponential backoff on transient errors."""
    last_exc: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            resp = client.get(url)
            resp.raise_for_status()
            return resp.json()
        except (httpx.HTTPError, ValueError) as exc:
            last_exc = exc
            if attempt < max_attempts:
                time.sleep(backoff_sec * attempt)
    raise RuntimeError(f"Failed to fetch {url} after {max_attempts} attempts: {last_exc}")


def parse_ioda_payload(
    payload: dict,
    entity_type: str,
    entity_code: str,
    target_date: date,
) -> tuple[list[dict], list[dict]]:
    """Parse one IODA /signals/raw response into scalar signal rows and probe rows.

    Scalar datasources (`bgp`, `ping-slash24`, `merit-nt`, `gtr`, `gtr-norm`) emit
    numeric values. Structured probe datasources (`ping-slash24-loss` and
    `ping-slash24-latency`) emit lists of team-aggregated dicts that are merged
    by `(entity_type, entity_code, signal_ts, team)`. Unknown list-valued
    datasources (such as `gtr-sarima`) are safely ignored.
    """
    signals: list[dict] = []
    probes_by_key: dict[tuple[str, str, str, str], dict] = {}
    signal_date_str = target_date.isoformat()

    data_groups = payload.get("data") or []
    series_list = data_groups[0] if data_groups and isinstance(data_groups[0], list) else []

    for series in series_list:
        datasource = series.get("datasource")
        start_epoch = series.get("from")
        step = series.get("step")
        values = series.get("values") or []
        if not datasource or start_epoch is None or not step:
            continue

        for idx, raw_val in enumerate(values):
            if raw_val is None:
                continue

            ts_epoch = int(start_epoch) + idx * int(step)
            ts_dt = datetime.fromtimestamp(ts_epoch, tz=timezone.utc)
            if ts_dt.date() != target_date:
                continue
            signal_ts = ts_dt.isoformat()

            if datasource in SCALAR_DATASOURCES:
                if isinstance(raw_val, (int, float)) and not isinstance(raw_val, bool):
                    signals.append(
                        {
                            "entity_type": entity_type,
                            "entity_code": str(entity_code),
                            "datasource": datasource,
                            "signal_ts": signal_ts,
                            "signal_date": signal_date_str,
                            "value": float(raw_val),
                        }
                    )
                continue

            if datasource not in {PROBE_LOSS_DATASOURCE, PROBE_LATENCY_DATASOURCE}:
                continue
            if not isinstance(raw_val, list):
                continue

            for entry in raw_val:
                if not isinstance(entry, dict):
                    continue
                team = str(entry.get("team") or "default")
                agg = entry.get("agg_values") or {}
                key = (entity_type, str(entity_code), signal_ts, team)
                row = probes_by_key.setdefault(
                    key,
                    {
                        "entity_type": entity_type,
                        "entity_code": str(entity_code),
                        "signal_ts": signal_ts,
                        "signal_date": signal_date_str,
                        "team": team,
                        "probe_count": None,
                        "loss_pct": None,
                        "min_latency_ms": None,
                        "p10_latency_ms": None,
                        "median_latency_ms": None,
                        "mean_latency_ms": None,
                        "p90_latency_ms": None,
                        "max_latency_ms": None,
                    },
                )
                if datasource == PROBE_LOSS_DATASOURCE:
                    if agg.get("probe_count") is not None:
                        row["probe_count"] = int(agg["probe_count"])
                    if agg.get("loss_pct") is not None:
                        row["loss_pct"] = float(agg["loss_pct"])
                elif datasource == PROBE_LATENCY_DATASOURCE:
                    latency_map = {
                        "min_latency": "min_latency_ms",
                        "p10_latency": "p10_latency_ms",
                        "median_latency": "median_latency_ms",
                        "mean_latency": "mean_latency_ms",
                        "p90_latency": "p90_latency_ms",
                        "max_latency": "max_latency_ms",
                    }
                    for src_key, dst_key in latency_map.items():
                        if agg.get(src_key) is not None:
                            row[dst_key] = float(agg[src_key])

    probes = sorted(
        probes_by_key.values(),
        key=lambda r: (r["entity_type"], r["entity_code"], r["signal_ts"], r["team"]),
    )
    signals.sort(
        key=lambda r: (r["entity_type"], r["entity_code"], r["datasource"], r["signal_ts"])
    )
    return signals, probes


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, sort_keys=True) + "\n")


def fetch_ioda_date(target_date: date, out_root: Path) -> dict:
    """Fetch one UTC day of IODA signals and probes for all operators and country/ID."""
    start_dt = datetime(
        target_date.year, target_date.month, target_date.day, 0, 0, tzinfo=timezone.utc
    )
    end_dt = start_dt + timedelta(days=1)
    t0 = int(start_dt.timestamp())
    t1 = int(end_dt.timestamp())

    entities: list[tuple[str, str]] = [("asn", str(asn)) for asn in OPERATOR_ASNS] + [
        ("country", "ID")
    ]

    all_signals: list[dict] = []
    all_probes: list[dict] = []

    with httpx.Client(timeout=30.0, headers={"User-Agent": USER_AGENT}) as client:
        for entity_type, entity_code in entities:
            url = f"{IODA_BASE_URL}/{entity_type}/{entity_code}?from={t0}&until={t1}"
            payload = _fetch_json_with_retry(client, url)
            sigs, probs = parse_ioda_payload(payload, entity_type, entity_code, target_date)
            all_signals.extend(sigs)
            all_probes.extend(probs)

    day_dir = out_root / target_date.strftime("%Y/%m/%d")
    _write_jsonl(day_dir / "signals.jsonl", all_signals)
    _write_jsonl(day_dir / "probes.jsonl", all_probes)

    metadata = {
        "source": "CAIDA / Georgia Tech IODA API v2",
        "date": target_date.isoformat(),
        "window_utc": {"from": t0, "until": t1},
        "entities": [f"{et}/{ec}" for et, ec in entities],
        "signal_rows": len(all_signals),
        "probe_rows": len(all_probes),
        "fetched_at_utc": datetime.now(tz=timezone.utc).isoformat(),
    }
    (day_dir / "metadata.json").write_text(
        json.dumps(metadata, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return metadata


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, default=None, help="Single UTC date")
    parser.add_argument(
        "--start-date",
        type=date.fromisoformat,
        default=None,
        help="Start UTC date for backfill range",
    )
    parser.add_argument("--days", type=int, default=1, help="Number of days from --start-date")
    parser.add_argument("--out", type=Path, default=Path("data/landing/ioda"))
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.date and args.start_date:
        raise SystemExit("Pass either --date or --start-date, not both.")

    if args.start_date:
        dates = [args.start_date + timedelta(days=offset) for offset in range(args.days)]
    elif args.date:
        dates = [args.date]
    else:
        dates = [datetime.now(tz=timezone.utc).date() - timedelta(days=1)]

    for day in dates:
        meta = fetch_ioda_date(day, args.out)
        print(
            f"[IODA] {meta['date']}: {meta['signal_rows']} signals, "
            f"{meta['probe_rows']} probes -> {args.out / day.strftime('%Y/%m/%d')}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
