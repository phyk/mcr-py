"""Map osmtools' speed-limit classification to km/h.

osmtools records only what OSM states, as three edge columns:

- ``maxspeed_kmh``: explicit numeric limit (null if none),
- ``maxspeed_zone``: implicit-limit tag without its country prefix
  (``DE:urban`` -> ``urban``),
- ``highway``: road class.

National rules live here as plain dicts. The defaults follow German law
(StVO); pass other dicts for other countries.
"""

import polars as pl

# Must match `SpeedZone::ALL` / `Highway::ALL` in osmtools/src/pbfextractor/speed_class.rs.
SPEED_ZONE = pl.Enum(
    [
        "urban",
        "rural",
        "motorway",
        "zone30",
        "zone20",
        "living_street",
        "walk",
        "bicycle_road",
        "none",
    ]
)
HIGHWAY = pl.Enum(
    [
        "motorway",
        "trunk",
        "primary",
        "secondary",
        "tertiary",
        "motorway_link",
        "trunk_link",
        "primary_link",
        "secondary_link",
        "tertiary_link",
        "unclassified",
        "residential",
        "living_street",
        "service",
        "other",
    ]
)

# Assumed top speed where there is no limit (Autobahn advisory speed).
DE_MAX_KMH = 130

DE_ZONE_KMH: dict[str, int] = {
    "urban": 50,
    "rural": 100,
    "motorway": DE_MAX_KMH,
    "none": DE_MAX_KMH,
    "zone30": 30,
    "zone20": 20,
    "bicycle_road": 30,
    "living_street": 10,
    "walk": 10,
}

# Fallback when a way has no maxspeed tag at all.
DE_HIGHWAY_KMH: dict[str, int] = {
    "motorway": DE_MAX_KMH,
    "trunk": DE_MAX_KMH,
    "primary": 100,
    "secondary": 80,
    "trunk_link": 80,
    "tertiary": 70,
    "motorway_link": 70,
    "primary_link": 70,
    "secondary_link": 70,
    "tertiary_link": 70,
    "service": 30,
    "living_street": 5,
}
DE_HIGHWAY_DEFAULT_KMH = 50

SPEED_COLUMNS = ["maxspeed_kmh", "maxspeed_zone", "highway"]


def cast_speed_class(edges: pl.DataFrame) -> pl.DataFrame:
    """Cast osmtools' string columns to their Enums.

    The cast is strict: a value osmtools emits but this module does not know
    fails loudly instead of silently getting a default speed.
    """
    return edges.with_columns(
        pl.col("maxspeed_kmh").cast(pl.UInt32),
        pl.col("maxspeed_zone").cast(SPEED_ZONE),
        pl.col("highway").cast(HIGHWAY),
    )


def car_speed_kmh(
    zone_kmh: dict[str, int] = DE_ZONE_KMH,
    highway_kmh: dict[str, int] = DE_HIGHWAY_KMH,
    highway_default_kmh: int = DE_HIGHWAY_DEFAULT_KMH,
    max_kmh: int = DE_MAX_KMH,
) -> pl.Expr:
    """Free-flow speed: explicit limit, else zone, else road class; capped."""
    return (
        pl.coalesce(
            pl.col("maxspeed_kmh"),
            pl.col("maxspeed_zone").replace_strict(
                zone_kmh, default=None, return_dtype=pl.UInt32
            ),
            pl.col("highway").replace_strict(
                highway_kmh, default=highway_default_kmh, return_dtype=pl.UInt32
            ),
        )
        .clip(upper_bound=max_kmh)
        .alias("speed_kmh")
    )


def speed_source() -> pl.Expr:
    """Which column `car_speed_kmh` took its value from."""
    return (
        pl.when(pl.col("maxspeed_kmh").is_not_null())
        .then(pl.lit("tagged"))
        .when(pl.col("maxspeed_zone").is_not_null())
        .then(pl.lit("zone"))
        .otherwise(pl.lit("highway_default"))
        .cast(pl.Enum(["tagged", "zone", "highway_default"]))
        .alias("speed_source")
    )


def keep_fastest_parallel_edges(edges: pl.DataFrame) -> pl.DataFrame:
    """Keep one edge per (source, dest): the one with least travel time.

    osmtools keeps parallel edges of different speed class, because which is
    faster depends on the km/h mapping; resolve that once speeds are known.
    """
    return edges.sort(pl.col("length") / pl.col("speed_kmh")).unique(
        ["source_osm", "dest_osm"], keep="first", maintain_order=True
    )
