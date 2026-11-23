"""Run the MCR5 core loop for a reduced set of origins, with full paths.

Same migration as ``10_mcr5.py`` (drives mcr-rust's parallel ``run_mcr5``,
configured entirely from `config.toml`'s `[modes.*]`/`[mcr5] scenarios`
settings via `mcr_py.mcr5.scenarios`), but restricted to a handful of H3
start cells — useful for inspecting the per-label traversal paths of a few
origins without computing the whole city.

The old version passed ``disable_paths=False`` to the Python ``MCR5`` class.
The Rust pipeline always writes the traversal path for every surviving label
(``write_bags``), so "reduced paths" now just means "run over a reduced set of
start nodes": we filter the start-node parquet down to ``TARGET_H3_CELLS`` and
hand the filtered file to ``run_mcr5``.
"""

import json
import pathlib
import tomllib
import zoneinfo
from datetime import datetime

import polars as pl
from mcr_py.mcr5.mcr5 import build_config, build_graph, run_mcr5
from mcr_py.mcr5.scenarios import build_paths, build_scenarios
from mcr_py.utils.logger import rlog, setup
from mcr_py.visualize.routes import visualize_origin_routes

# H3 cells to run for, per city. 10 cells sampled at random (seed=42) from
# each city's walking start-node parquet (`start_nodes/<city>/walking.parquet`).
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


def write_filtered_start_nodes(
    src: str, h3_cells: list[str], dst: pathlib.Path
) -> pathlib.Path:
    """Filter a start-node parquet to `h3_cells` and write it to `dst`."""
    df = pl.read_parquet(src).filter(pl.col("h3_cell_id").is_in(h3_cells))
    dst.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(dst)
    rlog.info("Calculating for {} start nodes".format(len(df)))
    return dst


if __name__ == "__main__":
    with open(pathlib.Path(__file__).parent.resolve() / "config.toml", "rb") as f:
        settings = tomllib.load(f)

    setup(settings["run_type"]["run_type"])
    data_directory = pathlib.Path(__file__).parent.parent.resolve() / "data"
    base_directory = data_directory / settings["timestamp"]["timestamp"]
    mode_settings = settings["modes"]
    combos = settings["mcr5"]["scenarios"]
    enable_limit = settings["mcr5"]["enable_limit"]

    for city_name in settings["city"]:
        mcr5_output_path = base_directory / f"mcr5_results/{city_name}_reduced_paths"
        mcr5_output_path.mkdir(parents=True, exist_ok=True)
        paths = build_paths(base_directory, city_name)

        runtimes = {}
        for combo in combos:
            for scenario in build_scenarios(
                combo, mode_settings, paths, enable_limit=enable_limit
            ):
                start = datetime.now(tz=zoneinfo.ZoneInfo("Europe/Berlin"))
                rlog.info(f"[{city_name}] Building graph and config for {scenario.key}")

                graph = build_graph(**scenario.graph_kwargs)
                rlog.info("Graph has {} nodes".format(graph.node_count()))

                loaded_at = datetime.now(tz=zoneinfo.ZoneInfo("Europe/Berlin"))
                load_time = loaded_at - start

                output_path = mcr5_output_path / scenario.key
                config = build_config(out_dir=str(output_path), **scenario.config_kwargs)

                start_nodes = write_filtered_start_nodes(
                    scenario.start_nodes,
                    TARGET_H3_CELLS[city_name],
                    output_path / "_start_nodes.parquet",
                )

                rlog.info(
                    f"[{city_name}] Running MCR5 for {scenario.key} (parallel over start nodes)"
                )
                run_mcr5(str(start_nodes), config, graph)

                run_time = datetime.now(tz=zoneinfo.ZoneInfo("Europe/Berlin")) - loaded_at
                total_time = datetime.now(tz=zoneinfo.ZoneInfo("Europe/Berlin")) - start
                runtimes[scenario.key] = {
                    "load_time": str(load_time),
                    "run_time": str(run_time),
                    "total_time": str(total_time),
                }

        with open(mcr5_output_path / "runtimes.json", "w") as f:
            json.dump(runtimes, f)

        # Render per-origin route maps for the cells just routed.
        graph_dir = base_directory / "graph" / city_name
        viz_dir = base_directory / "visualize"
        for cell_id in TARGET_H3_CELLS[city_name]:
            rlog.info(f"[{city_name}] Rendering route map for {cell_id}")
            visualize_origin_routes(
                results_dir=mcr5_output_path,
                graph_dir=graph_dir,
                poi_path=graph_dir / "poi_nodes.parquet",
                cell_id=cell_id,
                output_path=viz_dir / f"{city_name}_routes_{cell_id}.html",
                zoom=13,
                gtfs_dir=base_directory / "gtfs_clean" / city_name,
                pt_start_times=settings["modes"]["public_transport"]["start_times"],
            )
