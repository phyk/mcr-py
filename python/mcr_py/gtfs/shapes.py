"""Add trip shapes (``shapes.txt``) to a GTFS feed by map-matching it onto OSM.

Runs `pfaedle <https://github.com/ad-freiburg/pfaedle>`_, which routes every
trip's stop sequence over the OSM rail/tram/road network and writes the
resulting geometry as ``shapes.txt`` (plus ``trips.shape_id`` and
``stop_times.shape_dist_traveled``). Only the visualization uses the shapes;
routing ignores them.
"""

import os
import pathlib
import shutil
import subprocess
import tempfile
import zipfile

from mcr_py.utils.logger import rlog

SHAPES_FILE = "shapes.txt"


def add_shapes(
    gtfs_zip: pathlib.Path,
    osm_file: pathlib.Path,
    pfaedle_bin: str = "pfaedle",
    config: pathlib.Path | None = None,
) -> None:
    """Map-match `gtfs_zip` onto `osm_file` with pfaedle, rewriting the zip in place.

    :param gtfs_zip: GTFS zip to add shapes to (overwritten).
    :param osm_file: OSM extract covering the feed (.osm.pbf or .osm[.bz2|.gz]).
    :param pfaedle_bin: pfaedle executable name or path.
    :param config: pfaedle config file (MOT profiles); ``None`` uses pfaedle's
        installed default configuration.
    :raises FileNotFoundError: If the pfaedle executable can't be found.
    :raises subprocess.CalledProcessError: If pfaedle fails.
    """
    exe = shutil.which(pfaedle_bin)
    if exe is None:
        msg = f"pfaedle executable '{pfaedle_bin}' not found; install it or set [gtfs] pfaedle_bin"
        raise FileNotFoundError(msg)

    # pfaedle writes large temporary files to $TMPDIR; keep them next to the feed.
    with tempfile.TemporaryDirectory(dir=gtfs_zip.parent, prefix=".pfaedle-") as tmp:
        tmp_dir = pathlib.Path(tmp)
        out_dir = tmp_dir / "out"
        cmd = [exe, "-x", str(osm_file), "-o", str(out_dir)]
        if config is not None:
            cmd += ["-c", str(config)]
        cmd.append(str(gtfs_zip))
        rlog.debug(f"Running {' '.join(cmd)}")
        result = subprocess.run(  # noqa: S603 - exe resolved via shutil.which
            cmd,
            env={**os.environ, "TMPDIR": str(tmp_dir)},
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode != 0:
            rlog.error(result.stdout[-4000:] + result.stderr[-4000:])
            raise subprocess.CalledProcessError(
                result.returncode, cmd, result.stdout, result.stderr
            )
        if not (out_dir / SHAPES_FILE).exists():
            msg = f"pfaedle finished but wrote no {SHAPES_FILE} to {out_dir}"
            raise RuntimeError(msg)

        tmp_zip = tmp_dir / gtfs_zip.name
        with zipfile.ZipFile(tmp_zip, "w", zipfile.ZIP_DEFLATED) as zf:
            for f in sorted(out_dir.glob("*.txt")):
                zf.write(f, f.name)
        shutil.move(tmp_zip, gtfs_zip)
