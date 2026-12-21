"""GTFS line metadata (name + vehicle type) for the indexed mcr-rust GTFS parquets.

The indexed parquets under ``gtfs_clean/<city>/`` only carry dense integers
(``route_idx``/``trip_idx``/``stop_idx``). The cropped GTFS zip next to them
(``gtfs_clean/<city>.zip``) still has the human-readable ``routes.txt`` /
``stops.txt``. ``load_gtfs_lines`` re-runs ``mcr_py.gtfs.clean.clean`` on that
zip and replays the id -> idx assignment of ``mcr_py.gtfs.index`` to attach a
line name and a vehicle type to every ``route_idx``.

If the zip has a ``shapes.txt`` (added by pfaedle, see ``mcr_py.gtfs.shapes``),
each route also gets the shape of its first trip, so legs can be drawn along the
actual track/street (``GtfsLines.leg_shape``).
"""

from __future__ import annotations

import pathlib
import zipfile
from dataclasses import dataclass, field
from functools import cached_property

import numpy as np
import polars as pl
from shapely.geometry import LineString, Point
from shapely.ops import substring

from mcr_py.gtfs import archive, clean
from mcr_py.gtfs.shapes import SHAPES_FILE
from mcr_py.gtfs.snap import STOP_NODES_FILE
from mcr_py.utils import key

# GTFS route_type (basic + common extended codes) -> display type
_BASIC_TYPES = {
    0: "Tram",
    1: "Subway",
    2: "Train",
    3: "Bus",
    4: "Ferry",
    5: "Cable tram",
    6: "Gondola",
    7: "Funicular",
    11: "Trolleybus",
    12: "Monorail",
}

# Extended route types: (first, last, display type)
_EXTENDED_TYPES = (
    (100, 199, "Train"),
    (200, 299, "Bus"),
    (400, 499, "Subway"),
    (700, 799, "Bus"),
    (800, 899, "Trolleybus"),
    (900, 999, "Tram"),
    (1000, 1099, "Ferry"),
)

# Display order + colours (RGBA) for the layers / legend.
TYPE_COLOR: dict[str, list[int]] = {
    "Train": [190, 18, 60, 220],
    "Subway": [29, 78, 216, 220],
    "Tram": [8, 145, 178, 220],
    "Bus": [126, 34, 206, 200],
    "Ferry": [2, 132, 199, 220],
    "Other": [100, 116, 139, 200],
}
TYPE_WIDTH: dict[str, int] = {
    "Train": 4,
    "Subway": 4,
    "Tram": 3,
    "Bus": 2,
    "Ferry": 3,
    "Other": 2,
}


def route_type_name(route_type: int) -> str:
    """Display type for a GTFS ``route_type`` code; unknown codes -> ``Other``."""
    if route_type in _BASIC_TYPES:
        name = _BASIC_TYPES[route_type]
    else:
        name = next((n for lo, hi, n in _EXTENDED_TYPES if lo <= route_type <= hi), "Other")
    return name if name in TYPE_COLOR else "Other"


@dataclass
class GtfsLines:
    """Indexed GTFS with line info.

    stops:        stop_idx, stop_lat, stop_lon, stop_name
    routes:       route_idx, line, type   (``line`` = route_short_name)
    route_stops:  route_idx -> ordered stop_idx list (from the first trip of the route)
    route_shapes: route_idx -> shape (lon/lat LineString) of that same first trip;
                  empty when the feed has no ``shapes.txt``
    route_shape_ids: route_idx -> GTFS ``shape_id`` of that shape
    """

    stops: pl.DataFrame
    routes: pl.DataFrame
    route_stops: dict[int, list[int]]
    route_shapes: dict[int, LineString] = field(default_factory=dict)
    route_shape_ids: dict[int, str] = field(default_factory=dict)
    # Distance along the shape of each stop of the route, from the feed's
    # ``shape_dist_traveled``; routes without it are projected on first use.
    _offsets: dict[int, list[float]] = field(default_factory=dict, repr=False)

    def leg_shape(self, route_idx: int, start: int, end: int) -> LineString | None:
        """Shape of `route_idx` between its `start`-th and `end`-th stop, if known."""
        line = self.route_shapes.get(route_idx)
        if line is None:
            return None
        if route_idx not in self._offsets:
            self._offsets[route_idx] = self._stop_offsets(route_idx, line)
        offsets = self._offsets[route_idx]
        piece = substring(line, offsets[start], offsets[end])
        return piece if isinstance(piece, LineString) and piece.length > 0 else None

    def _stop_offsets(self, route_idx: int, line: LineString) -> list[float]:
        """Distance along `line` of each stop of the route, non-decreasing.

        Each stop is projected onto the remainder of the shape after the previous
        stop, so loops and out-and-back shapes resolve to the right pass.
        """
        offsets, prev = [], 0.0
        for s in self.route_stops[route_idx]:
            rest = substring(line, prev, line.length)
            if isinstance(rest, LineString) and rest.length > 0:
                prev += rest.project(Point(self._stop_lonlat[s]))
            offsets.append(prev)
        return offsets

    @cached_property
    def _stop_lonlat(self) -> dict[int, tuple[float, float]]:
        return {
            idx: (lon, lat)
            for idx, lon, lat in self.stops.select(
                "stop_idx", "stop_lon", "stop_lat"
            ).iter_rows()
        }


def load_gtfs_lines(gtfs_dir: pathlib.Path) -> GtfsLines:
    """Load line names/types for ``gtfs_dir`` (indexed parquets) from its sibling ``.zip``."""
    zip_path = gtfs_dir.with_suffix(".zip")
    dfs = clean.clean(zip_path)
    trips_df, stops_df, routes_df = dfs[key.TRIPS_KEY], dfs[key.STOPS_KEY], dfs[key.ROUTES_KEY]

    # Same assignment as `gtfs_to_indexed_parquet`.
    stops = (
        stops_df.select("stop_id", "stop_name", "stop_lat", "stop_lon")
        .sort("stop_id")
        .with_row_index("stop_idx")
        .with_columns(pl.col("stop_idx").cast(pl.UInt32))
    )
    route_ids = (
        trips_df.select("route_id")
        .unique(maintain_order=True)
        .sort("route_id")
        .with_row_index("route_idx")
        .with_columns(pl.col("route_idx").cast(pl.UInt32))
    )
    info = (
        routes_df.drop_nulls("route_id")
        .unique("route_id")
        .select(
            "route_id",
            pl.col("route_short_name").fill_null(pl.col("route_long_name")).alias("line"),
            pl.col("route_type")
            .map_elements(route_type_name, return_dtype=pl.String)
            .alias("type"),
        )
    )
    routes = route_ids.join(info, on="route_id", how="left").select(
        "route_idx",
        pl.col("line").fill_null("?"),
        pl.col("type").fill_null("Other"),
    )

    # Stop sequence per route: first trip of each route in the indexed parquets.
    trips = pl.read_parquet(gtfs_dir / "trips.parquet")
    first_trip = trips.group_by("route_idx").agg(pl.col("trip_idx").min())
    seq = (
        pl.read_parquet(gtfs_dir / "stop_times.parquet")
        .join(first_trip, left_on="trip_idx", right_on="trip_idx", how="inner")
        .sort("trip_idx", "stop_sequence")
        .group_by("route_idx", maintain_order=True)
        .agg(pl.col("stop_idx"))
    )
    route_stops = dict(zip(seq["route_idx"].to_list(), seq["stop_idx"].to_list(), strict=True))
    shapes, shape_ids, offsets = _load_route_shapes(
        zip_path, trips_df, dfs[key.STOP_TIMES_KEY], route_ids, first_trip
    )
    return GtfsLines(
        stops=stops,
        routes=routes,
        route_stops=route_stops,
        route_shapes=shapes,
        route_shape_ids=shape_ids,
        _offsets=offsets,
    )


def _load_route_shapes(
    zip_path: pathlib.Path,
    trips_df: pl.DataFrame,
    stop_times_df: pl.DataFrame,
    route_ids: pl.DataFrame,
    first_trip: pl.DataFrame,
) -> tuple[dict[int, LineString], dict[int, str], dict[int, list[float]]]:
    """Shape, ``shape_id`` and stop offsets of each route's first trip, by route_idx.

    All empty without ``shapes.txt``.
    """
    with zipfile.ZipFile(zip_path) as zf:
        if SHAPES_FILE not in zf.namelist() or "shape_id" not in trips_df.columns:
            return {}, {}, {}
        shapes_df = archive.read_file(zf, SHAPES_FILE)

    # Same trip_id -> trip_idx assignment as `gtfs_to_indexed_parquet`.
    trip_shape = (
        trips_df.select("trip_id", "route_id", pl.col("shape_id").cast(pl.String))
        .join(route_ids, on="route_id", how="inner")
        .sort("trip_id")
        .with_row_index("trip_idx")
        .with_columns(pl.col("trip_idx").cast(pl.UInt32))
        .join(first_trip, on="trip_idx", how="inner")
        .drop_nulls("shape_id")
    )
    lines = {
        sid: LineString(list(zip(lons, lats, strict=True)))
        for sid, lons, lats in (
            shapes_df.with_columns(pl.col("shape_id").cast(pl.String))
            .sort("shape_id", "shape_pt_sequence")
            .group_by("shape_id", maintain_order=True)
            .agg("shape_pt_lon", "shape_pt_lat")
            .filter(pl.col("shape_pt_lon").list.len() >= 2)
            .iter_rows()
        )
    }
    ids = {
        ridx: sid
        for ridx, sid in trip_shape.select("route_idx", "shape_id").iter_rows()
        if sid in lines
    }
    offsets = _feed_offsets(shapes_df, stop_times_df, trip_shape, lines)
    return {ridx: lines[sid] for ridx, sid in ids.items()}, ids, offsets


def _feed_offsets(
    shapes_df: pl.DataFrame,
    stop_times_df: pl.DataFrame,
    trip_shape: pl.DataFrame,
    lines: dict[str, LineString],
) -> dict[int, list[float]]:
    """route_idx -> distance along its shape of each stop, from ``shape_dist_traveled``.

    Unlike projecting the stops, this is exact where a shape passes a place twice.
    Routes with missing values are left out.
    """
    dist = "shape_dist_traveled"
    if dist not in shapes_df.columns or dist not in stop_times_df.columns:
        return {}
    # The feed's unit is arbitrary (pfaedle: metres), LineString lengths are degrees.
    scales = {
        sid: (np.array(dists, dtype=float), np.array(lines[sid].coords))
        for sid, dists in shapes_df.with_columns(pl.col("shape_id").cast(pl.String))
        .sort("shape_id", "shape_pt_sequence")
        .group_by("shape_id", maintain_order=True)
        .agg(pl.col(dist).cast(pl.Float64))
        .iter_rows()
        if sid in lines and None not in dists
    }
    lengths = {
        sid: np.concatenate([[0.0], np.hypot(*np.diff(xy, axis=0).T).cumsum()])
        for sid, (_, xy) in scales.items()
    }
    stop_dists = (
        stop_times_df.select("trip_id", "stop_sequence", pl.col(dist).cast(pl.Float64))
        .join(trip_shape.select("trip_id", "route_idx", "shape_id"), on="trip_id")
        .sort("route_idx", "stop_sequence")
        .group_by("route_idx", "shape_id", maintain_order=True)
        .agg(dist)
    )
    return {
        ridx: np.interp(dists, scales[sid][0], lengths[sid]).tolist()
        for ridx, sid, dists in stop_dists.iter_rows()
        if sid in scales and None not in dists
    }


def connections_in_cells(
    gtfs: GtfsLines,
    cells: frozenset[str],
    resolution: int = 9,
) -> pl.DataFrame:
    """Stop-to-stop connections with both ends inside ``cells``.

    One row per unordered stop pair and vehicle type, with the sorted, comma-joined
    ``lines`` that serve it. Columns: type, lines, a_lat, a_lon, b_lat, b_lon,
    a_name, b_name, coords. ``coords`` is the [lon, lat] geometry of the connection,
    cut from the shape of a serving route (see ``GtfsLines.leg_shape``), or just the
    two stops when no serving route has a shape.
    """
    import h3

    stops = gtfs.stops
    stop_cell = {
        idx: h3.latlng_to_cell(lat, lon, resolution)
        for idx, lat, lon in stops.select("stop_idx", "stop_lat", "stop_lon").iter_rows()
    }
    in_area = {idx for idx, c in stop_cell.items() if c in cells}

    line_of = dict(zip(gtfs.routes["route_idx"], gtfs.routes["line"], strict=True))
    type_of = dict(zip(gtfs.routes["route_idx"], gtfs.routes["type"], strict=True))

    pairs: dict[tuple[int, int, str], set[str]] = {}
    # One (route_idx, position of a) per pair whose route has a shape, for the geometry.
    shaped_hop: dict[tuple[int, int, str], tuple[int, int]] = {}
    for ridx, stop_list in gtfs.route_stops.items():
        vehicle = type_of[ridx]
        for i, (a, b) in enumerate(zip(stop_list, stop_list[1:], strict=False)):
            if a in in_area and b in in_area and a != b:
                pair = (min(a, b), max(a, b), vehicle)
                pairs.setdefault(pair, set()).add(line_of[ridx])
                if ridx in gtfs.route_shapes:
                    shaped_hop.setdefault(pair, (ridx, i))

    pos = {
        idx: (lat, lon, name)
        for idx, lat, lon, name in stops.select(
            "stop_idx", "stop_lat", "stop_lon", "stop_name"
        ).iter_rows()
    }
    rows = []
    for (a, b, vehicle), lines in pairs.items():
        hop = shaped_hop.get((a, b, vehicle))
        geom = gtfs.leg_shape(hop[0], hop[1], hop[1] + 1) if hop else None
        coords = (
            [list(c) for c in geom.coords]
            if geom is not None
            else [[pos[a][1], pos[a][0]], [pos[b][1], pos[b][0]]]
        )
        rows.append(
            {
                "type": vehicle,
                "lines": ", ".join(sorted(lines, key=_natural_key)),
                "a_lat": pos[a][0],
                "a_lon": pos[a][1],
                "a_name": pos[a][2],
                "b_lat": pos[b][0],
                "b_lon": pos[b][1],
                "b_name": pos[b][2],
                "coords": coords,
            }
        )
    return pl.DataFrame(
        rows,
        schema={
            "type": pl.String,
            "lines": pl.String,
            "a_lat": pl.Float64,
            "a_lon": pl.Float64,
            "a_name": pl.String,
            "b_lat": pl.Float64,
            "b_lon": pl.Float64,
            "b_name": pl.String,
            "coords": pl.List(pl.List(pl.Float64)),
        },
    )


def _natural_key(s: str) -> tuple[int, int, str]:
    """Sort '2' < '10' < 'RE1'."""
    return (0, int(s), s) if s.isdigit() else (1, 0, s)


class LegMatcher:
    """Identify which GTFS line(s) a public-transport leg of a route path rode.

    A leg is the run of consecutive path nodes tagged public transport; each node is
    the OSM node a stop snapped to (``stop_nodes.parquet``, the same mapping the router
    used). Every route that visits the leg's stops in order is a candidate.
    """

    def __init__(self, gtfs: GtfsLines, gtfs_dir: pathlib.Path) -> None:
        self._gtfs = gtfs
        stop_nodes = pl.read_parquet(gtfs_dir / STOP_NODES_FILE)
        self._node_stops: dict[int, set[int]] = {}
        for stop_idx, osm_id in stop_nodes.select("stop_idx", "osm_id").iter_rows():
            self._node_stops.setdefault(osm_id, set()).add(stop_idx)
        self._line_type = {
            r: (line, typ)
            for r, line, typ in gtfs.routes.select("route_idx", "line", "type").iter_rows()
        }
        self._stop_routes: dict[int, set[int]] = {}
        for ridx, stop_list in gtfs.route_stops.items():
            for s in stop_list:
                self._stop_routes.setdefault(s, set()).add(ridx)

    def match(self, node_ids: list[int]) -> tuple[str, str]:
        """(lines, type) for a leg given its OSM node id sequence.

        ``lines`` is the comma-joined candidate lines (several if the timetable alone
        can't tell them apart); ``type`` is the single vehicle type or ``/``-joined.
        """
        matched = self._matched_routes(node_ids)
        if not matched:
            return "?", "Other"
        lines = sorted({self._line_type[r][0] for r in matched}, key=_natural_key)
        types = sorted({self._line_type[r][1] for r in matched})
        return ", ".join(lines), "/".join(types)

    def shape(self, node_ids: list[int]) -> LineString | None:
        """Track/street geometry of a leg, cut from the first matched route's shape.

        ``None`` when no matched route has a shape (e.g. the feed has no ``shapes.txt``).
        """
        for ridx, positions in sorted(self._matched_routes(node_ids).items()):
            geom = self._gtfs.leg_shape(ridx, positions[0], positions[-1])
            if geom is not None:
                return geom
        return None

    def _matched_routes(self, node_ids: list[int]) -> dict[int, list[int]]:
        """route_idx -> positions in its stop list of the leg's stops, for every route
        that visits them in order."""
        node_stops = [self._node_stops.get(n, set()) for n in node_ids]
        if not node_stops or any(not s for s in node_stops):
            return {}
        cands = set.intersection(
            *(
                set().union(*(self._stop_routes.get(s, set()) for s in stops))
                for stops in node_stops
            )
        )
        return {r: pos for r in cands if (pos := self._positions(r, node_stops)) is not None}

    def _positions(self, ridx: int, node_stops: list[set[int]]) -> list[int] | None:
        """Positions in the route's stop list where it visits `node_stops` in order."""
        positions: list[int] = []
        for i, s in enumerate(self._gtfs.route_stops[ridx]):
            if s in node_stops[len(positions)]:
                positions.append(i)
                if len(positions) == len(node_stops):
                    return positions
        return None
