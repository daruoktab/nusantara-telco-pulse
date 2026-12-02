"""Offline unit tests for IODA API payload parsing."""

from __future__ import annotations

from datetime import date, datetime, timezone

from ingest.fetch_ioda import parse_ioda_payload


def test_parse_ioda_scalar_and_nested_probe_payload() -> None:
    target = date(2026, 11, 26)
    t0 = int(datetime(2026, 11, 26, 0, 0, tzinfo=timezone.utc).timestamp())

    payload = {
        "type": "signals",
        "data": [
            [
                {
                    "datasource": "bgp",
                    "from": t0,
                    "step": 300,
                    "values": [1386, None, 1388],
                },
                {
                    "datasource": "gtr-sarima",
                    "from": t0,
                    "step": 1800,
                    "values": [[{"country_code": "ID", "agg_values": {"observed": 123}}]],
                },
                {
                    "datasource": "ping-slash24-loss",
                    "from": t0,
                    "step": 600,
                    "values": [
                        [
                            {
                                "asn": "4761",
                                "team": "team-2",
                                "agg_values": {"loss_pct": 15.26, "probe_count": 321},
                            }
                        ],
                        None,
                    ],
                },
                {
                    "datasource": "ping-slash24-latency",
                    "from": t0,
                    "step": 600,
                    "values": [
                        [
                            {
                                "asn": "4761",
                                "team": "team-2",
                                "agg_values": {
                                    "min_latency": 218,
                                    "p10_latency": 237,
                                    "median_latency": 248,
                                    "mean_latency": 255.055,
                                    "p90_latency": 270,
                                    "max_latency": 493,
                                },
                            }
                        ],
                        None,
                    ],
                },
            ]
        ],
    }

    signals, probes = parse_ioda_payload(payload, "asn", "4761", target)

    # Null values and gtr-sarima must be skipped cleanly
    assert len(signals) == 2
    assert signals[0]["datasource"] == "bgp"
    assert signals[0]["value"] == 1386.0
    assert signals[1]["value"] == 1388.0
    assert signals[1]["signal_ts"] == datetime.fromtimestamp(t0 + 600, tz=timezone.utc).isoformat()

    # Loss and latency on same (entity, ts, team) must merge into 1 probe row
    assert len(probes) == 1
    probe = probes[0]
    assert probe["entity_code"] == "4761"
    assert probe["team"] == "team-2"
    assert probe["probe_count"] == 321
    assert probe["loss_pct"] == 15.26
    assert probe["median_latency_ms"] == 248.0
    assert probe["p90_latency_ms"] == 270.0
    assert probe["max_latency_ms"] == 493.0


def test_parse_ioda_skips_out_of_date_timestamps() -> None:
    target = date(2026, 11, 26)
    next_day = int(datetime(2026, 11, 27, 0, 0, tzinfo=timezone.utc).timestamp())
    payload = {
        "data": [
            [
                {
                    "datasource": "bgp",
                    "from": next_day - 300,
                    "step": 300,
                    "values": [100, 101],
                }
            ]
        ]
    }
    signals, probes = parse_ioda_payload(payload, "asn", "4761", target)
    assert len(signals) == 1
    assert signals[0]["signal_date"] == "2026-11-26"
    assert probes == []
