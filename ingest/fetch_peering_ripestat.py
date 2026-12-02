"""Fetch real operator peering & BGP routing snapshots from PeeringDB and RIPEstat."""

from __future__ import annotations

import argparse
import ipaddress
import json
import time
from datetime import date, datetime, timezone
from pathlib import Path

import httpx

from ingest.catalog import OPERATOR_ASNS

PEERINGDB_BASE = "https://www.peeringdb.com/api"
RIPESTAT_BASE = "https://stat.ripe.net/data"
USER_AGENT = "nusantara-telco-pulse/0.1.0"


def _get_json(
    client: httpx.Client,
    url: str,
    max_attempts: int = 3,
    timeout: float = 20.0,
) -> dict:
    last_exc: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            resp = client.get(url, timeout=timeout)
            resp.raise_for_status()
            return resp.json()
        except (httpx.HTTPError, ValueError) as exc:
            last_exc = exc
            if attempt < max_attempts:
                time.sleep(1.5 * attempt)
    raise RuntimeError(f"GET {url} failed after {max_attempts} attempts: {last_exc}")


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, sort_keys=True) + "\n")


def _count_announced_space(prefixes: list[dict]) -> tuple[int, int, int, int]:
    """Compute exact IPv4 prefix/IP counts and IPv6 prefix / /48 counts from RIPEstat."""
    v4_nets = [
        ipaddress.ip_network(p["prefix"], strict=False)
        for p in prefixes
        if p.get("prefix") and ":" not in p["prefix"]
    ]
    v6_nets = [
        ipaddress.ip_network(p["prefix"], strict=False)
        for p in prefixes
        if p.get("prefix") and ":" in p["prefix"]
    ]
    v4_ips = sum(net.num_addresses for net in v4_nets)
    v6_48s = sum(1 << max(48 - net.prefixlen, 0) for net in v6_nets)
    return len(v4_nets), v4_ips, len(v6_nets), v6_48s


def fetch_peering_ripestat(snapshot_date: date, out_root: Path) -> dict:
    """Fetch PeeringDB network/IXP metadata and RIPEstat BGP routing status."""
    asn_csv = ",".join(str(asn) for asn in OPERATOR_ASNS)
    snap_str = snapshot_date.isoformat()

    with httpx.Client(timeout=20.0, headers={"User-Agent": USER_AGENT}) as client:
        net_payload = _get_json(client, f"{PEERINGDB_BASE}/net?asn__in={asn_csv}")
        ix_payload = _get_json(client, f"{PEERINGDB_BASE}/netixlan?asn__in={asn_csv}")
        net_ids = ",".join(str(item["id"]) for item in net_payload.get("data", []))
        fac_payload = (
            _get_json(client, f"{PEERINGDB_BASE}/netfac?net_id__in={net_ids}")
            if net_ids
            else {"data": []}
        )

        network_rows = [
            {
                "asn": int(item["asn"]),
                "peeringdb_id": int(item["id"]),
                "name": item.get("name"),
                "website": item.get("website") or None,
                "info_traffic": item.get("info_traffic") or None,
                "info_prefixes4": int(item.get("info_prefixes4") or 0),
                "info_prefixes6": int(item.get("info_prefixes6") or 0),
                "ix_count": int(item.get("ix_count") or 0),
                "fac_count": int(item.get("fac_count") or 0),
                "policy_general": item.get("policy_general") or None,
                "snapshot_date": snap_str,
            }
            for item in net_payload.get("data", [])
        ]

        ix_rows = [
            {
                "asn": int(item["asn"]),
                "ix_id": int(item["ix_id"]),
                "ix_name": item.get("name"),
                "speed_mbps": int(item.get("speed") or 0),
                "ipaddr4": item.get("ipaddr4") or None,
                "ipaddr6": item.get("ipaddr6") or None,
                "is_rs_peer": bool(item.get("is_rs_peer")),
                "operational": bool(item.get("operational", True)),
                "snapshot_date": snap_str,
            }
            for item in ix_payload.get("data", [])
        ]

        allowed_asns = set(OPERATOR_ASNS)
        facility_rows = [
            {
                "asn": int(item["local_asn"]),
                "fac_id": int(item["fac_id"]),
                "fac_name": item.get("name"),
                "city": item.get("city") or None,
                "country": item.get("country") or None,
                "snapshot_date": snap_str,
            }
            for item in fac_payload.get("data", [])
            if item.get("local_asn") is not None
            and item.get("fac_id") is not None
            and int(item["local_asn"]) in allowed_asns
        ]

        ripestat_rows: list[dict] = []
        for asn in OPERATOR_ASNS:
            overview = _get_json(client, f"{RIPESTAT_BASE}/as-overview/data.json?resource=AS{asn}")
            announced_resp = _get_json(
                client,
                f"{RIPESTAT_BASE}/announced-prefixes/data.json?resource=AS{asn}",
                timeout=25.0,
            )

            ov_data = overview.get("data") or {}
            ann_data = announced_resp.get("data") or {}
            v4_prefixes, v4_ips, v6_prefixes, v6_48s = _count_announced_space(
                ann_data.get("prefixes") or []
            )

            # routing-status can time out on very large ASNs (e.g., AS7713); enrich best-effort
            rt_data: dict = {}
            try:
                rt_resp = _get_json(
                    client,
                    f"{RIPESTAT_BASE}/routing-status/data.json?resource=AS{asn}",
                    max_attempts=1,
                    timeout=5.0,
                )
                rt_data = rt_resp.get("data") or {}
            except RuntimeError:
                rt_data = {}

            vis = rt_data.get("visibility") or {}
            vis_v4 = vis.get("v4") or {}
            vis_v6 = vis.get("v6") or {}
            nbr = rt_data.get("observed_neighbours")
            if isinstance(nbr, dict):
                obs_neighbours = int(nbr.get("left") or 0) + int(nbr.get("right") or 0)
            elif nbr is not None:
                obs_neighbours = int(nbr)
            else:
                obs_neighbours = None

            ripestat_rows.append(
                {
                    "asn": asn,
                    "holder": ov_data.get("holder"),
                    "announced": bool(ov_data.get("announced")),
                    "v4_prefixes": v4_prefixes,
                    "v4_ips": v4_ips,
                    "v6_prefixes": v6_prefixes,
                    "v6_48s": v6_48s,
                    "v4_ris_peers_seeing": vis_v4.get("ris_peers_seeing"),
                    "v4_ris_peers_total": vis_v4.get("total_ris_peers"),
                    "v6_ris_peers_seeing": vis_v6.get("ris_peers_seeing"),
                    "v6_ris_peers_total": vis_v6.get("total_ris_peers"),
                    "observed_neighbours": obs_neighbours,
                    "query_time": rt_data.get("query_time") or ann_data.get("query_endtime"),
                    "snapshot_date": snap_str,
                }
            )

    day_dir = out_root / snapshot_date.strftime("%Y/%m/%d")
    _write_jsonl(day_dir / "networks.jsonl", network_rows)
    _write_jsonl(day_dir / "ix_links.jsonl", ix_rows)
    _write_jsonl(day_dir / "facilities.jsonl", facility_rows)
    _write_jsonl(day_dir / "ripestat_routing.jsonl", ripestat_rows)

    metadata = {
        "sources": ["PeeringDB API", "RIPEstat Data API"],
        "snapshot_date": snap_str,
        "networks_rows": len(network_rows),
        "ix_links_rows": len(ix_rows),
        "facilities_rows": len(facility_rows),
        "ripestat_rows": len(ripestat_rows),
        "fetched_at_utc": datetime.now(tz=timezone.utc).isoformat(),
    }
    (day_dir / "metadata.json").write_text(
        json.dumps(metadata, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return metadata


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--date",
        type=date.fromisoformat,
        default=datetime.now(tz=timezone.utc).date(),
        help="Snapshot date (YYYY-MM-DD)",
    )
    parser.add_argument("--out", type=Path, default=Path("data/landing/peering"))
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    meta = fetch_peering_ripestat(args.date, args.out)
    print(
        f"[PEERING/RIPESTAT] {meta['snapshot_date']}: {meta['networks_rows']} networks, "
        f"{meta['ix_links_rows']} IX links, {meta['facilities_rows']} facilities, "
        f"{meta['ripestat_rows']} RIPEstat rows"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
