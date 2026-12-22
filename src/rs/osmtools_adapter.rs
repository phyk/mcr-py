use log::info;
use osmtools::boundary::_load_osm_boundary;
use osmtools::download::{download, ExistingFileMode};
use osmtools::extractor::{_load_osm_networks, _load_osm_pois};
use osmtools::nearest_node::add_nearest_node_to_geo_df;
use polars::prelude::DataFrame;
use pyo3::prelude::*;
use pyo3_polars::PyDataFrame;
use std::collections::HashMap;

#[pyclass]
#[derive(Clone)]
pub enum DownloadMode {
    LocalOnly,
    Overwrite,
    Reuse,
    Error,
}

impl From<DownloadMode> for ExistingFileMode {
    fn from(mode: DownloadMode) -> Self {
        match mode {
            DownloadMode::LocalOnly => ExistingFileMode::LocalOnly,
            DownloadMode::Overwrite => ExistingFileMode::Overwrite,
            DownloadMode::Reuse => ExistingFileMode::Reuse,
            DownloadMode::Error => ExistingFileMode::Error,
        }
    }
}

#[pyfunction]
pub fn add_nearest_node_to_df(
    py: Python,
    geo_df: PyDataFrame,
    nodes_to_match: PyDataFrame,
    target_crs: i64,
) -> PyDataFrame {
    let result = py.allow_threads(|| {
        add_nearest_node_to_geo_df(
            geo_df.into(),
            &nodes_to_match.into(),
            target_crs.try_into().unwrap(),
        )
        .unwrap()
    });
    PyDataFrame(result)
}

#[pyfunction]
pub fn download_osm_data(py: Python, city_name: &str, archive_path: &str, mode: DownloadMode) -> String {
    py.allow_threads(|| {
        let result = download(&city_name.into(), &archive_path.into(), mode.into())
            .expect("Download process errored");
        result.to_str().expect("Path not convertible to string").into()
    })
}

#[pyfunction]
pub fn load_osm_boundary(
    py: Python,
    city_name: &str,
    name_filter: &str,
    admin_level: &str,
    archive_path: &str,
    mode: DownloadMode,
) -> Vec<(Vec<(f64, f64)>, Vec<Vec<(f64, f64)>>)> {
    py.allow_threads(|| {
        info!("Loading administrative boundary for {} from {}", name_filter, city_name);
        _load_osm_boundary(city_name, name_filter, admin_level, archive_path, mode.into())
    })
}

/// Loads the walking, cycling and driving networks with a single read of the
/// pbf file. Returns `{"walking": (nodes, edges), "cycling": ..., "driving": ...}`
/// and writes each network's nodes and edges as parquet files to `outpath`.
#[pyfunction]
pub fn load_osm_networks(
    py: Python,
    city_name: &str,
    geometry_vec: Vec<(f64, f64)>,
    cycling_reverse_edges: bool,
    archive_path: &str,
    outpath: &str,
    mode: DownloadMode,
) -> HashMap<&'static str, (PyDataFrame, PyDataFrame)> {
    let result = py.allow_threads(|| {
        info!("Loading walking, cycling and driving networks from {}", city_name);
        _load_osm_networks(
            city_name,
            geometry_vec,
            &cycling_reverse_edges,
            archive_path,
            outpath,
            mode.into(),
        )
    });
    let frames = |(nodes, edges): (DataFrame, DataFrame)| (PyDataFrame(nodes), PyDataFrame(edges));
    HashMap::from([
        ("walking", frames(result.walking)),
        ("cycling", frames(result.cycling)),
        ("driving", frames(result.driving)),
    ])
}

#[pyfunction]
#[pyo3(signature = (city_name, geometry_vec, archive_path, outpath, mode, nodes_to_match_df=None, nodes_to_match_path=None))]
pub fn load_osm_pois(
    py: Python,
    city_name: &str,
    geometry_vec: Vec<(f64, f64)>,
    archive_path: &str,
    outpath: &str,
    mode: DownloadMode,
    nodes_to_match_df: Option<PyDataFrame>,
    nodes_to_match_path: Option<&str>,
) -> PyDataFrame {
    let result = py.allow_threads(|| {
        info!("Loading POIs from {}", city_name);
        let val_df: DataFrame;
        let df: Option<&DataFrame> = match nodes_to_match_df {
            Some(val) => {
                val_df = val.into();
                Some(&val_df)
            }
            None => None,
        };
        _load_osm_pois(
            city_name,
            geometry_vec,
            archive_path,
            nodes_to_match_path,
            df,
            outpath,
            mode.into(),
        )
    });
    PyDataFrame(result)
}
