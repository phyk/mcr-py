import pathlib

import polars as pl
import pytest
from mcr_py.osm.speeds import (
    car_speed_kmh,
    cast_speed_class,
    keep_fastest_parallel_edges,
    speed_source,
)

OSMTOOLS_DRIVING_EDGES = (
    pathlib.Path(__file__).parents[2] / "osmtools/test/bruegge_driving_edges.parquet"
)


def edges(rows: list[tuple]) -> pl.DataFrame:
    return cast_speed_class(
        pl.DataFrame(
            rows,
            schema=[
                "source_osm",
                "dest_osm",
                "length",
                "maxspeed_kmh",
                "maxspeed_zone",
                "highway",
            ],
            orient="row",
        )
    )


def test_explicit_then_zone_then_highway() -> None:
    df = edges(
        [
            (1, 2, 100.0, 30, None, "primary"),  # tagged
            (1, 3, 100.0, None, "urban", "primary"),  # zone beats road class
            (1, 4, 100.0, None, "rural", "secondary"),
            (1, 5, 100.0, None, None, "residential"),  # road class
            (1, 6, 100.0, None, None, "other"),  # default
            (1, 7, 100.0, None, "none", "motorway"),  # capped
            (1, 8, 100.0, 160, None, "motorway"),  # capped
        ]
    ).with_columns(car_speed_kmh(), speed_source())
    assert df["speed_kmh"].to_list() == [30, 50, 100, 50, 50, 130, 130]
    assert df["speed_source"].to_list() == [
        "tagged",
        "zone",
        "zone",
        "highway_default",
        "highway_default",
        "zone",
        "tagged",
    ]


def test_mapping_is_swappable() -> None:
    df = edges([(1, 2, 100.0, None, "urban", "primary")])
    speed = df.select(car_speed_kmh(zone_kmh={"urban": 40}))["speed_kmh"]
    assert speed.to_list() == [40]


def test_unknown_class_fails_loudly() -> None:
    with pytest.raises(pl.exceptions.InvalidOperationError):
        edges([(1, 2, 100.0, None, None, "hovercraft_lane")])


def test_keep_fastest_parallel_edge() -> None:
    df = edges(
        [
            (1, 2, 100.0, None, None, "residential"),  # 50
            (1, 2, 100.0, 70, None, "primary"),  # 70: faster
            (2, 3, 10.0, None, None, "residential"),
        ]
    ).with_columns(car_speed_kmh())
    out = keep_fastest_parallel_edges(df).sort("source_osm")
    assert out["speed_kmh"].to_list() == [70, 50]


@pytest.mark.skipif(not OSMTOOLS_DRIVING_EDGES.exists(), reason="osmtools test output missing")
def test_enums_cover_osmtools_output() -> None:
    df = cast_speed_class(pl.read_parquet(OSMTOOLS_DRIVING_EDGES)).with_columns(
        car_speed_kmh()
    )
    assert df["highway"].null_count() == 0
    assert df["speed_kmh"].null_count() == 0
