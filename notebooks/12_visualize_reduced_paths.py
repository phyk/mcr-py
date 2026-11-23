"""Render per-origin route maps from existing reduced-path MCR5 results.

Visualization-only counterpart to ``11_mcr5_reduced_paths.py``: reads the
results it wrote to ``mcr5_results/<city>_reduced_paths`` and renders one HTML
map per H3 cell in ``TARGET_H3_CELLS``. Cells without results are skipped.

Output: data/<timestamp>/visualize/<city>_routes_<cell_id>.html
"""

import pathlib
import tomllib

from mcr_py.utils.logger import rlog, setup
from mcr_py.visualize.routes import visualize_origin_routes

# H3 cells to render, per city. Must be a subset of the cells routed by
# `11_mcr5_reduced_paths.py`.
TARGET_H3_CELLS = {
    "cologne": [
        "891fa18aba7ffff",
        "891fa19a9dbffff",
        "891fa1894d7ffff",
        "891fa19a1a7ffff",
        "891fa18b22fffff",
        "891fa188213ffff",
        "891fa188283ffff",
        "891fa565b5bffff",
        "891fa188113ffff",
    ],
    "berlin": [
        "891f18b0ccfffff",
        "891f1d48247ffff",
        "891f18b6613ffff",
        "891f1d4810fffff",
        "891f18b1cafffff",
        "891f18846c7ffff",
        "891f1d4dccfffff",
        "891f18a2517ffff",
        "891f1d4818fffff",
        "891f1886033ffff",
    ],
}


if __name__ == "__main__":
    with open(pathlib.Path(__file__).parent.resolve() / "config.toml", "rb") as f:
        settings = tomllib.load(f)

    setup(settings["run_type"]["run_type"])
    data_directory = pathlib.Path(__file__).parent.parent.resolve() / "data"
    base_directory = data_directory / settings["timestamp"]["timestamp"]

    for city_name in settings["city"]:
        results_dir = base_directory / f"mcr5_results/{city_name}_reduced_paths"
        graph_dir = base_directory / "graph" / city_name
        viz_dir = base_directory / "visualize"

        for cell_id in TARGET_H3_CELLS.get(city_name, []):
            rlog.info(f"[{city_name}] Rendering route map for {cell_id}")
            try:
                visualize_origin_routes(
                    results_dir=results_dir,
                    graph_dir=graph_dir,
                    poi_path=graph_dir / "poi_nodes.parquet",
                    cell_id=cell_id,
                    output_path=viz_dir / f"{city_name}_routes_{cell_id}.html",
                    zoom=13,
                    gtfs_dir=base_directory / "gtfs_clean" / city_name,
                    pt_start_times=settings["modes"]["public_transport"]["start_times"],
                )
            except ValueError as e:
                rlog.warning(f"[{city_name}] Skipping {cell_id}: {e}")
