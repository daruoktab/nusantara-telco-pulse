"""Canonical catalog of major Indonesian Telco Autonomous System Numbers (ASNs)."""

from __future__ import annotations

from dataclasses import asdict, dataclass


@dataclass(frozen=True)
class TelcoOperator:
    """Metadata for a major Indonesian telecommunications ASN."""

    asn: int
    operator_name: str
    operator_group: str
    is_ioh_group: bool
    operator_type: str


OPERATORS: tuple[TelcoOperator, ...] = (
    TelcoOperator(
        asn=4761,
        operator_name="Indosat",
        operator_group="Indosat Ooredoo Hutchison",
        is_ioh_group=True,
        operator_type="mobile_and_isp",
    ),
    TelcoOperator(
        asn=45727,
        operator_name="Tri (Hutchison 3)",
        operator_group="Indosat Ooredoo Hutchison",
        is_ioh_group=True,
        operator_type="mobile",
    ),
    TelcoOperator(
        asn=7713,
        operator_name="Telkom / IndiHome (TELIN)",
        operator_group="Telkom Group",
        is_ioh_group=False,
        operator_type="fixed_and_transit",
    ),
    TelcoOperator(
        asn=23693,
        operator_name="Telkomsel",
        operator_group="Telkom Group",
        is_ioh_group=False,
        operator_type="mobile",
    ),
    TelcoOperator(
        asn=24203,
        operator_name="XLSmart (XL Axiata)",
        operator_group="XLSmart Group",
        is_ioh_group=False,
        operator_type="mobile_and_isp",
    ),
    TelcoOperator(
        asn=18004,
        operator_name="Smartfren",
        operator_group="XLSmart Group",
        is_ioh_group=False,
        operator_type="mobile",
    ),
)

OPERATOR_ASNS: list[int] = [op.asn for op in OPERATORS]


def get_catalog_rows() -> list[dict]:
    """Return the operator catalog as JSON-serializable dictionaries."""
    return [asdict(op) for op in OPERATORS]
