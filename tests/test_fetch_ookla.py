"""Offline unit tests for Ookla quadkey conversion and Indonesia regional classification."""

from __future__ import annotations

import math

from ingest.fetch_ookla import classify_indonesia_location, ookla_parquet_url, quadkey_to_latlon


def _latlon_to_quadkey(lat: float, lon: float, level: int = 16) -> str:
    sin_lat = math.sin(lat * math.pi / 180.0)
    x = (lon + 180.0) / 360.0
    y = 0.5 - math.log((1.0 + sin_lat) / (1.0 - sin_lat)) / (4.0 * math.pi)
    map_size = 1 << level
    tile_x = min(max(int(x * map_size), 0), map_size - 1)
    tile_y = min(max(int(y * map_size), 0), map_size - 1)
    digits: list[str] = []
    for i in range(level, 0, -1):
        digit = 0
        mask = 1 << (i - 1)
        if tile_x & mask:
            digit += 1
        if tile_y & mask:
            digit += 2
        digits.append(str(digit))
    return "".join(digits)


def test_quadkey_roundtrip_major_indonesian_cities() -> None:
    cities = [
        ("Jakarta", -6.2088, 106.8456, "Java"),
        ("Surabaya", -7.2575, 112.7521, "Java"),
        ("Medan", 3.5952, 98.6722, "Sumatra"),
        ("Makassar", -5.1477, 119.4327, "Sulawesi"),
        ("Balikpapan", -1.2379, 116.8529, "Kalimantan"),
        ("Jayapura", -2.5916, 140.6690, "Maluku & Papua"),
    ]
    for name, lat, lon, expected_region in cities:
        qk = _latlon_to_quadkey(lat, lon, level=16)
        assert qk[:3] in {"132", "133", "310", "311"}
        r_lat, r_lon = quadkey_to_latlon(qk)
        assert abs(r_lat - lat) < 0.01
        assert abs(r_lon - lon) < 0.01
        classified = classify_indonesia_location(r_lat, r_lon)
        assert classified == (expected_region, name)


def test_neighboring_countries_excluded() -> None:
    # Singapore, Kuala Lumpur, Kuching (Sarawak), Dili (Timor-Leste)
    assert classify_indonesia_location(1.3521, 103.8198) is None
    assert classify_indonesia_location(3.1390, 101.6869) is None
    assert classify_indonesia_location(1.5533, 110.3592) is None
    assert classify_indonesia_location(-8.5569, 125.5603) is None


def test_ookla_url_builder() -> None:
    from datetime import date

    url = ookla_parquet_url(date(2026, 7, 1), "mobile")
    assert url == (
        "https://ookla-open-data.s3.us-west-2.amazonaws.com/"
        "parquet/performance/type=mobile/year=2026/quarter=3/"
        "2026-07-01_performance_mobile_tiles.parquet"
    )
