import json

import pytest

from flag_drop.site_data import (
    CARD_INPUTS,
    SITE_EXTRACTS_DIR,
    cards_from_extracts,
    congestion_card,
    recovery_card,
    ride_hail_card,
)


def payload(rows: list[dict], first: str = "2023-01", last: str = "2026-09") -> dict:
    return {"source": "test", "first_month": first, "last_month": last, "rows": rows}


def flow(month: str, service: str, flow: str, trips: int) -> dict:
    return {"month": month, "service": service, "flow": flow, "trips": trips}


def test_congestion_card_sums_inbound_trips_per_year():
    card = congestion_card(
        payload(
            [
                flow("2023-12", "yellow", "into", 999),
                flow("2024-01", "yellow", "into", 100),
                flow("2024-01", "yellow", "within", 50),
                flow("2024-02", "yellow", "into", 60),
                flow("2025-01", "yellow", "into", 120),
                flow("2024-01", "fhvhv", "into", 300),
                flow("2025-01", "fhvhv", "into", 330),
                flow("2025-01", "green", "into", 7),
            ]
        )
    )
    assert card["inbound"] == {"yellow": {"before": 160, "after": 120}, "fhvhv": {"before": 300, "after": 330}}
    assert card["thumbnail"] == [
        {"month": "2023-12", "trips": 999},
        {"month": "2024-01", "trips": 100},
        {"month": "2024-02", "trips": 60},
        {"month": "2025-01", "trips": 120},
    ]


def share(month: str, geography: str, low, high, usable: bool = True) -> dict:
    return {"month": month, "geography": geography, "share_low_pct": low, "share_high_pct": high, "usable": usable}


def test_ride_hail_card_takes_the_first_month_and_the_latest_usable_one():
    card = ride_hail_card(
        payload(
            [
                share("2015-01", "citywide", 4.0, 9.0),
                share("2019-02", "citywide", 60.0, 60.0),
                share("2019-02", "Queens", 80.0, 80.0),
                share("2019-03", "citywide", 61.0, 61.0, usable=False),
            ]
        )
    )
    assert card["first"] == {"month": "2015-01", "low": 4.0, "high": 9.0}
    assert card["latest"] == {"month": "2019-02", "low": 60.0, "high": 60.0}
    assert card["thumbnail"][-1] == {"month": "2019-03", "low": None, "high": None}


def test_ride_hail_card_refuses_a_series_with_nothing_usable():
    with pytest.raises(ValueError, match="no usable"):
        ride_hail_card(payload([share("2015-01", "citywide", 4.0, 9.0, usable=False)]))


def index(month: str, service: str, value, usable: bool = True, series_break: bool = False, geography="citywide"):
    return {
        "month": month,
        "service": service,
        "geography": geography,
        "trips": 1,
        "index": value if usable else None,
        "usable": usable,
        "series_break": series_break,
    }


def test_recovery_card_takes_the_latest_published_citywide_index_per_service():
    card = recovery_card(
        payload(
            [
                index("2026-05", "yellow", 60.0),
                index("2026-05", "green", 30.0),
                index("2026-05", "ride_hail", 110.0),
                index("2026-06", "yellow", 55.0, series_break=True),
                index("2026-06", "yellow", 20.0, geography="Bronx"),
                index("2026-06", "ride_hail", 112.0, usable=False),
            ]
        )
    )
    assert card["latest"] == {
        "ride_hail": {"month": "2026-05", "index": 110.0},
        "yellow": {"month": "2026-06", "index": 55.0},
    }
    assert card["low"] == {"month": "2026-06", "index": 55.0}
    assert {p["service"] for p in card["thumbnail"]} == {"yellow", "ride_hail"}
    assert [p["series_break"] for p in card["thumbnail"] if p["service"] == "yellow"] == [False, True]


def _committed(name: str) -> dict:
    return json.loads((SITE_EXTRACTS_DIR / name).read_text())


def test_committed_cards_agree_with_committed_story_extracts():
    expected = cards_from_extracts({name: _committed(name) for name in CARD_INPUTS})
    assert _committed("story_cards.json") == expected


def test_recovery_card_takes_the_first_of_equal_lows_as_the_story_does():
    card = recovery_card(
        payload(
            [
                index("2020-04", "yellow", 9.0),
                index("2020-04", "ride_hail", 20.0),
                index("2020-05", "yellow", 9.0),
                index("2020-05", "ride_hail", 25.0),
            ]
        )
    )
    assert card["low"] == {"month": "2020-04", "index": 9.0}
