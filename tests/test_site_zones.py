"""Zone outlines: ring winding for d3-geo, and the congestion zone areas from the dbt seed."""

from flag_drop.site_zones import _signed_area, crz_areas, rewind

CCW = [[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [0.0, 0.0]]
CW = CCW[::-1]


def test_signed_area_is_positive_counter_clockwise():
    assert _signed_area(CCW) == 1.0
    assert _signed_area(CW) == -1.0


def test_exterior_becomes_clockwise_and_holes_counter_clockwise():
    hole = [[0.25, 0.25], [0.25, 0.75], [0.75, 0.75], [0.75, 0.25], [0.25, 0.25]]  # clockwise
    polygon = rewind({"type": "Polygon", "coordinates": [[*map(list, CCW)], [*map(list, hole)]]})
    exterior, inner = polygon["coordinates"]
    assert _signed_area(exterior) < 0
    assert _signed_area(inner) > 0


def test_multipolygon_parts_are_rewound_and_correct_rings_kept():
    geometry = rewind({"type": "MultiPolygon", "coordinates": [[[*map(list, CCW)]], [[*map(list, CW)]]]})
    assert [_signed_area(part[0]) < 0 for part in geometry["coordinates"]] == [True, True]
    assert geometry["coordinates"][1][0] == CW


def test_crz_areas_come_from_the_seed():
    areas = crz_areas()
    assert areas[161] == "inside"  # Midtown Center
    assert areas[43] == "boundary"  # Central Park
    assert 1 not in areas  # Newark Airport: outside, by default
