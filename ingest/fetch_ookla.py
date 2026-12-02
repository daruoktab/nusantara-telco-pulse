"""Fetch real Speedtest Open Data tiles from AWS S3 filtered to Indonesia.

Uses DuckDB HTTPFS predicate pushdown on quadkey prefixes ('132','133','310','311')
to avoid downloading full global Parquet files, then maps each Bing Maps quadkey
to its exact center (lat, lon) and assigns Indonesian macro-region and nearest city.
"""

from __future__ import annotations

import argparse
import json
import math
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb
import httpx

OOKLA_S3_BASE = "https://ookla-open-data.s3.us-west-2.amazonaws.com/parquet/performance"
INDONESIA_QUADKEY_PREFIXES = ("132", "133", "310", "311")

# Regional bounding boxes tuned to cover Indonesian archipelago while trimming
# major non-Indonesian neighbors (Singapore, Peninsular Malaysia, Sabah/Sarawak,
# Brunei, Timor-Leste, PNG).
INDONESIA_REGIONS: tuple[tuple[str, float, float, float, float], ...] = (
    # (region_group, min_lat, max_lat, min_lon, max_lon)
    ("Java", -8.9, -5.8, 105.0, 114.7),
    ("Bali & Nusa Tenggara", -11.1, -8.0, 114.4, 125.2),
    ("Sumatra", -6.1, 5.9, 95.0, 106.2),
    ("Kalimantan", -4.3, 4.3, 108.5, 119.1),
    ("Sulawesi", -5.8, 2.1, 118.6, 125.4),
    ("Maluku & Papua", -9.2, 2.8, 125.3, 141.02),
)

MAJOR_CITIES: tuple[tuple[str, float, float], ...] = (
    ("Jakarta", -6.2088, 106.8456),
    ("Bandung", -6.9175, 107.6191),
    ("Semarang", -6.9667, 110.4167),
    ("Yogyakarta", -7.7956, 110.3695),
    ("Surabaya", -7.2575, 112.7521),
    ("Denpasar", -8.6705, 115.2126),
    ("Mataram", -8.5833, 116.1167),
    ("Kupang", -10.1772, 123.6070),
    ("Banda Aceh", 5.5483, 95.3238),
    ("Medan", 3.5952, 98.6722),
    ("Pekanbaru", 0.5071, 101.4478),
    ("Padang", -0.9471, 100.4172),
    ("Palembang", -2.9761, 104.7754),
    ("Bandar Lampung", -5.4292, 105.2610),
    ("Pontianak", -0.0263, 109.3425),
    ("Banjarmasin", -3.3194, 114.5908),
    ("Balikpapan", -1.2379, 116.8529),
    ("Makassar", -5.1477, 119.4327),
    ("Manado", 1.4748, 124.8421),
    ("Ambon", -3.6954, 128.1814),
    ("Jayapura", -2.5916, 140.6690),
)


def quadkey_to_latlon(quadkey: str) -> tuple[float, float]:
    """Convert a Bing Maps quadkey string to center (latitude, longitude) in EPSG:4326."""
    tile_x = 0
    tile_y = 0
    level = len(quadkey)
    for i in range(level):
        bit = level - i - 1
        mask = 1 << bit
        digit = quadkey[i]
        if digit == "1":
            tile_x |= mask
        elif digit == "2":
            tile_y |= mask
        elif digit == "3":
            tile_x |= mask
            tile_y |= mask
        elif digit != "0":
            raise ValueError(f"Invalid quadkey digit {digit!r} in {quadkey!r}")

    map_size = float(1 << level)
    norm_x = (tile_x + 0.5) / map_size - 0.5
    norm_y = 0.5 - (tile_y + 0.5) / map_size

    lon = 360.0 * norm_x
    lat = 90.0 - 360.0 * math.atan(math.exp(-norm_y * 2.0 * math.pi)) / math.pi
    return round(lat, 6), round(lon, 6)


def _in_excluded_neighbor(lat: float, lon: float) -> bool:
    """Exclude dense neighboring-country boxes that overlap Indonesian boxes."""
    # Singapore & southern Johor tip
    if 1.13 <= lat <= 2.5 and 102.5 <= lon <= 104.5:
        return True
    # Peninsular Malaysia west coast & central peninsula
    if 1.5 <= lat <= 6.8 and 99.6 <= lon <= 104.6:
        # Preserve Sumatra east coast up to ~103.8E below lat 1.5N; above 2.0N Malaysia dominates
        if lat >= 2.0 and lon >= 100.2:
            return True
    # Sarawak, Brunei, Sabah (northern Borneo)
    if lat >= 1.1 and 109.5 <= lon <= 119.2:
        # Kalimantan extends north to ~4.3N east of 115.5E (North Kalimantan),
        # while Sarawak/Brunei lie west of 115.6E above 1.2N and Sabah lies north of 4.1N.
        if lat > 4.25:
            return True
        if lon < 115.5 and lat > 1.25:
            return True
    # Timor-Leste eastern half
    if -9.6 <= lat <= -8.1 and 125.0 <= lon <= 127.3:
        return True
    return False


def classify_indonesia_location(lat: float, lon: float) -> tuple[str, str] | None:
    """Return (region_group, nearest_city) if coordinates fall in Indonesia, else None."""
    if _in_excluded_neighbor(lat, lon):
        return None

    matched_region: str | None = None
    for region_group, min_lat, max_lat, min_lon, max_lon in INDONESIA_REGIONS:
        if min_lat <= lat <= max_lat and min_lon <= lon <= max_lon:
            matched_region = region_group
            break

    if matched_region is None:
        return None

    nearest = min(
        MAJOR_CITIES,
        key=lambda c: (lat - c[1]) ** 2 + (lon - c[2]) ** 2,
    )[0]
    return matched_region, nearest


def ookla_parquet_url(quarter_date: date, network_type: str) -> str:
    """Build public AWS S3 HTTPS URL for an Ookla Open Data quarterly parquet file."""
    if network_type not in {"mobile", "fixed"}:
        raise ValueError(f"Unsupported network_type: {network_type}")
    quarter = (quarter_date.month - 1) // 3 + 1
    return (
        f"{OOKLA_S3_BASE}/type={network_type}/year={quarter_date.year}/"
        f"quarter={quarter}/{quarter_date.isoformat()}_performance_{network_type}_tiles.parquet"
    )


def _query_parquet_to_rows(
    parquet_source: str,
    quarter_date: date,
    network_type: str,
    use_httpfs: bool,
) -> list[dict]:
    con = duckdb.connect(":memory:")
    try:
        if use_httpfs:
            con.execute("INSTALL httpfs; LOAD httpfs;")
        prefixes = ", ".join(f"'{p}'" for p in INDONESIA_QUADKEY_PREFIXES)
        query = f"""
            SELECT
                quadkey,
                avg_d_kbps,
                avg_u_kbps,
                avg_lat_ms,
                avg_lat_down_ms,
                avg_lat_up_ms,
                tests,
                devices
            FROM read_parquet('{parquet_source}')
            WHERE LEFT(quadkey, 3) IN ({prefixes})
        """
        cursor = con.execute(query)
        cols = [desc[0] for desc in cursor.description]
        q_str = quarter_date.isoformat()
        rows: list[dict] = []
        for tup in cursor.fetchall():
            rec = dict(zip(cols, tup, strict=True))
            lat, lon = quadkey_to_latlon(rec["quadkey"])
            loc = classify_indonesia_location(lat, lon)
            if loc is None:
                continue
            region_group, nearest_city = loc
            rows.append(
                {
                    "quarter_date": q_str,
                    "network_type": network_type,
                    "quadkey": rec["quadkey"],
                    "lat": lat,
                    "lon": lon,
                    "region_group": region_group,
                    "nearest_city": nearest_city,
                    "avg_d_kbps": int(rec["avg_d_kbps"]),
                    "avg_u_kbps": int(rec["avg_u_kbps"]),
                    "avg_lat_ms": int(rec["avg_lat_ms"]),
                    "avg_lat_down_ms": (
                        int(rec["avg_lat_down_ms"]) if rec["avg_lat_down_ms"] is not None else None
                    ),
                    "avg_lat_up_ms": (
                        int(rec["avg_lat_up_ms"]) if rec["avg_lat_up_ms"] is not None else None
                    ),
                    "tests": int(rec["tests"]),
                    "devices": int(rec["devices"]),
                }
            )
        return rows
    finally:
        con.close()


def _download_fallback(url: str, cache_path: Path) -> Path:
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    if cache_path.exists() and cache_path.stat().st_size > 0:
        return cache_path
    with httpx.stream("GET", url, timeout=300.0, follow_redirects=True) as resp:
        resp.raise_for_status()
        with cache_path.open("wb") as handle:
            for chunk in resp.iter_bytes(chunk_size=1024 * 1024):
                handle.write(chunk)
    return cache_path


def fetch_ookla_quarter(
    quarter_date: date,
    network_types: list[str],
    out_root: Path,
) -> dict:
    """Fetch Ookla mobile/fixed Parquet tiles for Indonesia and save as JSONL."""
    q_dir = out_root / quarter_date.isoformat()
    q_dir.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}

    for net_type in network_types:
        url = ookla_parquet_url(quarter_date, net_type)
        try:
            rows = _query_parquet_to_rows(url, quarter_date, net_type, use_httpfs=True)
            mode = "duckdb_httpfs"
        except Exception:
            cache_file = q_dir / "_cache" / f"{quarter_date.isoformat()}_{net_type}.parquet"
            _download_fallback(url, cache_file)
            rows = _query_parquet_to_rows(
                cache_file.as_posix(), quarter_date, net_type, use_httpfs=False
            )
            mode = "local_download_fallback"

        out_path = q_dir / f"{net_type}_indonesia.jsonl"
        with out_path.open("w", encoding="utf-8") as handle:
            for row in rows:
                handle.write(json.dumps(row, sort_keys=True) + "\n")
        counts[net_type] = len(rows)
        print(
            f"[OOKLA] {quarter_date} ({net_type}, {mode}): "
            f"{len(rows)} Indonesia tiles -> {out_path}"
        )

    metadata = {
        "source": "Ookla Open Data (AWS S3 Open Data Registry)",
        "quarter_date": quarter_date.isoformat(),
        "tile_counts": counts,
        "fetched_at_utc": datetime.now(tz=timezone.utc).isoformat(),
    }
    (q_dir / "metadata.json").write_text(
        json.dumps(metadata, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return metadata


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quarter-date", type=date.fromisoformat, default=date(2026, 7, 1))
    parser.add_argument("--types", nargs="+", default=["mobile", "fixed"])
    parser.add_argument("--out", type=Path, default=Path("data/landing/ookla"))
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    fetch_ookla_quarter(args.quarter_date, args.types, args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
