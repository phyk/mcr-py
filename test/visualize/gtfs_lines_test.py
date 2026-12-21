import polars as pl
import pytest
from mcr_py.visualize.gtfs_lines import GtfsLines, _feed_offsets
from shapely.geometry import LineString

# Out along the x axis and back: stop 2 is passed twice, but served on the way back.
OUT_AND_BACK = LineString([(0, 0), (1, 0), (2, 0), (1, 0), (0, 0)])


def test_feed_offsets_pick_the_right_pass() -> None:
    shapes = pl.DataFrame(
        {
            "shape_id": ["s"] * 5,
            "shape_pt_sequence": [1, 2, 3, 4, 5],
            "shape_dist_traveled": [0.0, 100.0, 200.0, 300.0, 400.0],
        }
    )
    times = pl.DataFrame(
        {
            "trip_id": ["t"] * 3,
            "stop_sequence": [0, 1, 2],
            "shape_dist_traveled": [50.0, 300.0, 400.0],
        }
    )
    trip_shape = pl.DataFrame({"trip_id": ["t"], "route_idx": [7], "shape_id": ["s"]})
    offsets = _feed_offsets(shapes, times, trip_shape, {"s": OUT_AND_BACK})
    assert offsets == {7: pytest.approx([0.5, 3.0, 4.0])}

    gtfs = GtfsLines(
        stops=pl.DataFrame(),
        routes=pl.DataFrame(),
        route_stops={7: [1, 2, 3]},
        route_shapes={7: OUT_AND_BACK},
        _offsets=offsets,
    )
    leg = gtfs.leg_shape(7, 0, 1)
    assert leg is not None
    assert list(leg.coords) == [(0.5, 0), (1, 0), (2, 0), (1, 0)]


def test_feed_offsets_need_distances() -> None:
    shapes = pl.DataFrame({"shape_id": ["s"], "shape_pt_sequence": [1]})
    assert _feed_offsets(shapes, pl.DataFrame({"trip_id": ["t"]}), pl.DataFrame(), {}) == {}
