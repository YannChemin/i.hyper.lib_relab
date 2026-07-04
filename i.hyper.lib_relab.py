#!/usr/bin/env python
##############################################################################
# MODULE:    i.hyper.lib_relab
# AUTHOR(S): Spectral Feature Extraction and Interpretation Engine
# PURPOSE:   Harvest the Brown University Keck/NASA RELAB spectral library
#            local download into the same shared, source-tagged, partitioned
#            local spectral database used by i.hyper.lib_ecosis and
#            i.hyper.lib_usgs (GeoParquet by default, SQLite fallback),
#            usable by any i.hyper.* module.
# COPYRIGHT: (C) 2026 by the GRASS Development Team
# SPDX-License-Identifier: GPL-2.0-or-later
##############################################################################

# %module
# % description: Harvest a local RELAB (Brown University Keck/NASA) spectral library download into the shared local spectral database used by i.hyper.* modules
# % keyword: imagery
# % keyword: hyperspectral
# % keyword: spectral library
# % keyword: RELAB
# %end

# %option
# % key: input_dir
# % type: string
# % required: yes
# % description: Root directory of a local RELAB database download (containing catalogues/ and data/ subdirectories, e.g. RelabDatabase<date>/)
# % guisection: Input
# %end

# %option
# % key: output
# % type: string
# % required: no
# % description: Shared spectral library root directory (default: $HOME/grassdata/hyperspeclib -- the same fixed location used by i.hyper.lib_ecosis, i.hyper.lib_usgs and future i.hyper.lib_* harvesters)
# % guisection: Output
# %end

# %option
# % key: format
# % type: string
# % required: no
# % options: parquet,sqlite
# % answer: parquet
# % description: Storage backend. parquet supports fast partitioned/parallel columnar access; sqlite is a zero-extra-dependency fallback
# % guisection: Output
# %end

# %option
# % key: general_types
# % type: string
# % required: no
# % multiple: yes
# % description: Restrict ingestion to specific Sample_Catalogue GeneralType1 categories (e.g. Mineral,Rock,Sediment; default: all)
# % guisection: Input
# %end

# %option
# % key: stream_batch_size
# % type: integer
# % required: no
# % answer: 2000
# % description: Number of records buffered in memory per incremental write batch (bounds peak memory regardless of category size)
# % guisection: Input
# %end

# %flag
# % key: f
# % description: Force re-ingestion of categories already present in the library (default: skip categories whose source spectrum count hasn't grown since last ingestion)
# % guisection: Input
# %end

# %flag
# % key: k
# % description: Keep going on a per-spectrum fetch/parse error instead of aborting the whole run
# %end

from __future__ import annotations

import os
import re
import csv
import sys
import json
import sqlite3
import datetime
from typing import Optional

import grass.script as gs

SOURCE_DATABASE = "relab"
DEFAULT_LIBRARY_ROOT = os.path.join(os.path.expanduser("~"), "grassdata", "hyperspeclib")
MANIFEST_NAME = "_manifest.json"

# RELAB's data release, unlike USGS's DS1035, has no single citable DOI in
# the local download itself (catalogues/, ReadMeFirst.txt) -- source_url is
# intentionally left null rather than guessed; per-record traceability
# instead comes entirely from extra_metadata's local_spectrum_file path and
# the SpectrumID/SampleID identifiers, which any RELAB catalogue search can
# resolve back to the original record.
_SOURCE_URL = None
_SOURCE_API_URL = None

_CSV_ENCODING = "iso-8859-1"

# ---------------------------------------------------------------------------
# catalogues/*.txt (tab-separated, one header row, trailing empty columns)
# ---------------------------------------------------------------------------


def _read_tsv_rows(path: str):
    with open(path, encoding=_CSV_ENCODING, newline="") as f:
        reader = csv.DictReader(f, delimiter="\t")
        for row in reader:
            yield row


def _clean(row: dict, key: str) -> Optional[str]:
    val = row.get(key)
    if val is None:
        return None
    val = val.strip()
    return val or None


def load_sample_catalogue(catalogues_dir: str) -> dict:
    """SampleID -> sample-level metadata dict (mineralogy, texture, origin,
    PI code, etc.) -- one row per physical sample, joined against
    Spectra_Catalogue by SampleID below."""
    path = os.path.join(catalogues_dir, "Sample_Catalogue.txt")
    fields = ["SampleName", "PI", "GeneralType1", "GeneralType2", "Type1", "Type2",
              "SubType", "MinSize", "MaxSize", "Particulate", "Texture", "Origin",
              "Location", "Text"]
    samples = {}
    for row in _read_tsv_rows(path):
        sample_id = _clean(row, "SampleID")
        if not sample_id:
            continue
        samples[sample_id] = {k: _clean(row, k) for k in fields}
    return samples


def load_pi_address(catalogues_dir: str) -> dict:
    """PI code -> {full_name, affiliation}, for a human-readable
    'organization' field instead of the bare 3-letter PI code."""
    path = os.path.join(catalogues_dir, "PI_Address.txt")
    pi_map = {}
    if not os.path.isfile(path):
        return pi_map
    for row in _read_tsv_rows(path):
        code = _clean(row, "PI Code")
        if not code:
            continue
        pi_map[code] = {
            "full_name": _clean(row, "Full Name"),
            "affiliation": _clean(row, "Affiliation "),
        }
    return pi_map


def load_measurement_types(catalogues_dir: str) -> dict:
    """SpecCode -> {spectrometer, measurement_type}, for human-readable
    instrument context alongside each spectrum's raw SpecCode."""
    path = os.path.join(catalogues_dir, "MeasurementTypes.txt")
    spec_map = {}
    if not os.path.isfile(path):
        return spec_map
    for row in _read_tsv_rows(path):
        code = _clean(row, "SpecCode")
        if not code:
            continue
        spec_map[code] = {
            "spectrometer": _clean(row, "Spectrometer"),
            "measurement_mode": _clean(row, "MeasurementType"),
        }
    return spec_map


def _general_type_id(general_type: Optional[str]) -> str:
    if not general_type:
        return "Unclassified"
    sanitized = re.sub(r"[^A-Za-z0-9]+", "_", general_type).strip("_")
    return sanitized or "Unclassified"


def list_spectra_by_category(catalogues_dir: str, sample_catalogue: dict,
                              wanted_types: Optional[set]) -> dict:
    """Spectra_Catalogue.txt, joined against Sample_Catalogue by SampleID,
    grouped by (sanitized) GeneralType1 -- this catalogue-only pass is
    cheap (~34k small text rows) and lets the actual per-file spectral
    parsing below be organized into the same per-category batched-write
    units as i.hyper.lib_usgs's per-chapter grouping, without needing to
    touch any .asc file yet."""
    path = os.path.join(catalogues_dir, "Spectra_Catalogue.txt")
    fields = ["Date", "SpecCode", "Start", "Stop", "Resolution", "SourceAngle",
              "DetectAngle", "AzimuthAngle", "PhaseAngle", "Temperature",
              "Atmosphere", "ResearchType", "Reference"]
    groups: dict[str, list[dict]] = {}
    for row in _read_tsv_rows(path):
        spectrum_id = _clean(row, "SpectrumID")
        sample_id = _clean(row, "SampleID")
        if not spectrum_id or not sample_id:
            continue
        sample = sample_catalogue.get(sample_id)
        if sample is None:
            continue
        general_type = sample.get("GeneralType1")
        dataset_id = _general_type_id(general_type)
        if wanted_types is not None and dataset_id not in wanted_types:
            continue
        entry = {
            "spectrum_id": spectrum_id,
            "sample_id": sample_id,
            "dataset_title": general_type or "Unclassified",
            "spectrum_meta": {k: _clean(row, k) for k in fields},
        }
        groups.setdefault(dataset_id, []).append(entry)
    return groups

# ---------------------------------------------------------------------------
# data/<pi_code>/<sample_prefix>/<spectrum_id>.asc -- the spectrum itself
# ---------------------------------------------------------------------------


def spectrum_file_path(data_root: str, pi_code: str, sample_id: str, spectrum_id: str) -> str:
    return os.path.join(data_root, pi_code.lower(), sample_id[:2].lower(),
                         spectrum_id.lower() + ".asc")


def parse_asc_file(path: str) -> Optional[tuple[list[float], list[float]]]:
    """RELAB's .asc format: line 1 = number of data points N, then N lines
    of 'wavelength(nm) reflectance [stddev]' (space-delimited; stddev only
    present for some spectra and not carried into the common row schema),
    then trailing free-text (filename/comments) which is ignored."""
    with open(path, encoding=_CSV_ENCODING) as f:
        lines = f.readlines()
    if not lines:
        return None
    try:
        n = int(lines[0].strip())
    except ValueError:
        return None
    wavelengths, values = [], []
    for line in lines[1:1 + n]:
        parts = line.split()
        if len(parts) < 2:
            continue
        try:
            w, v = float(parts[0]), float(parts[1])
        except ValueError:
            continue
        wavelengths.append(w)
        values.append(v)
    if not wavelengths:
        return None
    pairs = sorted(zip(wavelengths, values), key=lambda p: p[0])
    return [p[0] for p in pairs], [p[1] for p in pairs]

# ---------------------------------------------------------------------------
# Record -> unified i.hyper.lib_* row schema (same schema as
# i.hyper.lib_ecosis and i.hyper.lib_usgs)
# ---------------------------------------------------------------------------


def build_row(dataset_id: str, entry: dict, data_root: str, sample_catalogue: dict,
              pi_address: dict, measurement_types: dict) -> Optional[dict]:
    spectrum_id = entry["spectrum_id"]
    sample_id = entry["sample_id"]
    sample = sample_catalogue.get(sample_id, {})
    pi_code = sample.get("PI") or ""

    path = spectrum_file_path(data_root, pi_code, sample_id, spectrum_id)
    if not os.path.isfile(path):
        return None
    parsed = parse_asc_file(path)
    if parsed is None:
        return None
    wavelengths, values = parsed

    pi_info = pi_address.get(pi_code, {})
    organization = pi_info.get("affiliation") or pi_info.get("full_name") or pi_code or None

    spec_meta = dict(entry["spectrum_meta"])
    spec_code = spec_meta.get("SpecCode") or ""
    instrument_info = measurement_types.get(spec_code, {})

    extra = {
        "sample_id": sample_id,
        "sample_name": sample.get("SampleName"),
        "pi_code": pi_code,
        "pi_full_name": pi_info.get("full_name"),
        "general_type1": sample.get("GeneralType1"),
        "general_type2": sample.get("GeneralType2"),
        "type1": sample.get("Type1"),
        "type2": sample.get("Type2"),
        "sub_type": sample.get("SubType"),
        "min_size": sample.get("MinSize"),
        "max_size": sample.get("MaxSize"),
        "particulate": sample.get("Particulate"),
        "texture": sample.get("Texture"),
        "origin": sample.get("Origin"),
        "location": sample.get("Location"),
        "sample_description": sample.get("Text"),
        "spectrometer_name": instrument_info.get("spectrometer"),
        "measurement_mode": instrument_info.get("measurement_mode"),
        "local_spectrum_file": path,
        **{f"spectra_catalogue_{k.lower()}": v for k, v in spec_meta.items() if v},
    }

    title = sample.get("SampleName") or sample_id

    return {
        "source_database": SOURCE_DATABASE,
        "dataset_id": dataset_id,
        "dataset_title": entry["dataset_title"],
        "record_id": spectrum_id,
        "organization": organization,
        "source_url": _SOURCE_URL,
        "source_api_url": _SOURCE_API_URL,
        "longitude": None,
        "latitude": None,
        "measurement_type": "reflectance",
        "wavelength_unit": "nm",
        "n_bands": len(wavelengths),
        "wavelengths": wavelengths,
        "values": values,
        "extra_metadata": json.dumps({**extra, "sample_title": title}, default=str),
        "ingest_date": datetime.datetime.now().isoformat(),
    }


def iter_row_batches(dataset_id: str, entries: list[dict], data_root: str,
                      sample_catalogue: dict, pi_address: dict, measurement_types: dict,
                      batch_size: int, keep_going: bool):
    """Yield lists of built rows, batch_size at a time -- mirrors
    i.hyper.lib_ecosis/i.hyper.lib_usgs's iter_row_batches() so all three
    harvesters feed the same incremental writer backends below."""
    batch = []
    for entry in entries:
        try:
            row = build_row(dataset_id, entry, data_root, sample_catalogue,
                             pi_address, measurement_types)
        except Exception as exc:
            msg = f"Could not parse spectrum {entry['spectrum_id']} ({entry['sample_id']}): {exc}"
            if keep_going:
                gs.warning(msg)
                continue
            gs.fatal(msg)
            return
        if row is not None:
            batch.append(row)
        if len(batch) >= batch_size:
            yield batch
            batch = []
    if batch:
        yield batch

# ---------------------------------------------------------------------------
# Manifest (per-category ingest bookkeeping, for incremental/skip-if-complete)
# ---------------------------------------------------------------------------


def load_manifest(root: str) -> dict:
    path = os.path.join(root, MANIFEST_NAME)
    if os.path.isfile(path):
        with open(path) as f:
            return json.load(f)
    return {}


def save_manifest(root: str, manifest: dict) -> None:
    path = os.path.join(root, MANIFEST_NAME)
    with open(path, "w") as f:
        json.dump(manifest, f, indent=2)


def manifest_key(dataset_id: str) -> str:
    return f"{SOURCE_DATABASE}:{dataset_id}"

# ---------------------------------------------------------------------------
# Parquet (GeoParquet when geometry present) backend -- identical schema and
# writer strategy to i.hyper.lib_ecosis / i.hyper.lib_usgs, so all three
# sources land in the same partitioned tree and are queryable together.
# ---------------------------------------------------------------------------

_PARQUET_SCHEMA_FIELDS = [
    ("source_database", "string"),
    ("dataset_id", "string"),
    ("dataset_title", "string"),
    ("record_id", "string"),
    ("organization", "string"),
    ("source_url", "string"),
    ("source_api_url", "string"),
    ("longitude", "double"),
    ("latitude", "double"),
    ("measurement_type", "string"),
    ("wavelength_unit", "string"),
    ("n_bands", "int32"),
    ("wavelengths", "list<double>"),
    ("values", "list<double>"),
    ("extra_metadata", "string"),
    ("ingest_date", "string"),
]


def _require_pyarrow():
    try:
        import pyarrow  # noqa: F401
        import pyarrow.parquet  # noqa: F401
    except ImportError:
        gs.fatal(
            "format=parquet requires the 'pyarrow' package "
            "(pip install pyarrow). Use format=sqlite for a "
            "zero-extra-dependency alternative."
        )


def _has_shapely() -> bool:
    try:
        import shapely  # noqa: F401
        return True
    except ImportError:
        return False


def _geoparquet_metadata() -> bytes:
    return json.dumps({
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": ["Point"],
                "crs": None,  # OGC:CRS84 (lon/lat WGS84), GeoParquet default
            }
        },
    }).encode()


def _rows_to_arrow_table(rows: list[dict], include_geometry: bool):
    """RELAB lab samples have no geolocation (longitude/latitude are
    always null), but include_geometry may still be True when this run
    writes into a shared library alongside geolocated sources -- an
    all-null geometry column costs almost nothing in Parquet and keeps
    every dataset_*.parquet file's schema identical, which ParquetWriter
    and cross-file pyarrow.dataset reads both require."""
    import pyarrow as pa

    columns = {name: [] for name, _ in _PARQUET_SCHEMA_FIELDS}
    for r in rows:
        for name, _ in _PARQUET_SCHEMA_FIELDS:
            columns[name].append(r.get(name))

    arrays = {
        "source_database": pa.array(columns["source_database"], type=pa.string()),
        "dataset_id": pa.array(columns["dataset_id"], type=pa.string()),
        "dataset_title": pa.array(columns["dataset_title"], type=pa.string()),
        "record_id": pa.array(columns["record_id"], type=pa.string()),
        "organization": pa.array(columns["organization"], type=pa.string()),
        "source_url": pa.array(columns["source_url"], type=pa.string()),
        "source_api_url": pa.array(columns["source_api_url"], type=pa.string()),
        "longitude": pa.array(columns["longitude"], type=pa.float64()),
        "latitude": pa.array(columns["latitude"], type=pa.float64()),
        "measurement_type": pa.array(columns["measurement_type"], type=pa.string()),
        "wavelength_unit": pa.array(columns["wavelength_unit"], type=pa.string()),
        "n_bands": pa.array(columns["n_bands"], type=pa.int32()),
        "wavelengths": pa.array(columns["wavelengths"], type=pa.list_(pa.float64())),
        "values": pa.array(columns["values"], type=pa.list_(pa.float64())),
        "extra_metadata": pa.array(columns["extra_metadata"], type=pa.string()),
        "ingest_date": pa.array(columns["ingest_date"], type=pa.string()),
    }

    if include_geometry:
        arrays["geometry"] = pa.array([None] * len(rows), type=pa.binary())

    return pa.table(arrays)


def write_parquet_dataset_streaming(root: str, dataset_id: str, batch_iter,
                                     include_geometry: bool) -> tuple[Optional[str], int]:
    """One Parquet file per GeneralType1 category, under a Hive-style
    source_database=relab/ partition -- readable together with
    i.hyper.lib_ecosis's source_database=ecosis/ and i.hyper.lib_usgs's
    source_database=usgs_splib07/ partitions by any consumer walking the
    shared library root."""
    import pyarrow.parquet as pq

    part_dir = os.path.join(root, f"source_database={SOURCE_DATABASE}")
    os.makedirs(part_dir, exist_ok=True)
    out_path = os.path.join(part_dir, f"dataset_{dataset_id}.parquet")

    writer = None
    n_total = 0
    try:
        for batch_rows in batch_iter:
            if not batch_rows:
                continue
            table = _rows_to_arrow_table(batch_rows, include_geometry)
            if writer is None:
                schema = table.schema
                if include_geometry:
                    schema = schema.with_metadata(
                        {**(schema.metadata or {}), b"geo": _geoparquet_metadata()})
                writer = pq.ParquetWriter(out_path, schema, compression="zstd")
            writer.write_table(table)
            n_total += len(batch_rows)
    finally:
        if writer is not None:
            writer.close()

    if n_total == 0:
        return None, 0
    return out_path, n_total

# ---------------------------------------------------------------------------
# SQLite backend (zero extra dependency) -- same table as the other
# i.hyper.lib_* harvesters
# ---------------------------------------------------------------------------

_SQLITE_DDL = """
CREATE TABLE IF NOT EXISTS spectra (
    source_database TEXT NOT NULL,
    dataset_id      TEXT NOT NULL,
    dataset_title   TEXT,
    record_id       TEXT NOT NULL,
    organization    TEXT,
    source_url      TEXT,
    source_api_url  TEXT,
    longitude       REAL,
    latitude        REAL,
    measurement_type TEXT,
    wavelength_unit TEXT,
    n_bands         INTEGER,
    wavelengths     TEXT,
    values_json     TEXT,
    extra_metadata  TEXT,
    ingest_date     TEXT,
    PRIMARY KEY (source_database, dataset_id, record_id)
);
CREATE INDEX IF NOT EXISTS idx_spectra_dataset ON spectra (source_database, dataset_id);
CREATE INDEX IF NOT EXISTS idx_spectra_geo ON spectra (longitude, latitude);
"""

_SQLITE_INSERT = (
    "INSERT OR REPLACE INTO spectra VALUES "
    "(:source_database,:dataset_id,:dataset_title,:record_id,:organization,"
    ":source_url,:source_api_url,:longitude,:latitude,:measurement_type,"
    ":wavelength_unit,:n_bands,:wavelengths,:values_json,:extra_metadata,:ingest_date)"
)


def write_sqlite_dataset_streaming(root: str, batch_iter) -> tuple[Optional[str], int]:
    db_path = os.path.join(root, "hyperspeclib.sqlite")
    con = sqlite3.connect(db_path)
    n_total = 0
    try:
        con.executescript(_SQLITE_DDL)
        for batch_rows in batch_iter:
            if not batch_rows:
                continue
            con.executemany(_SQLITE_INSERT, [
                {**r, "wavelengths": json.dumps(r["wavelengths"]),
                 "values_json": json.dumps(r["values"])}
                for r in batch_rows
            ])
            con.commit()
            n_total += len(batch_rows)
    finally:
        con.close()

    if n_total == 0:
        return None, 0
    return db_path, n_total

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main(options, flags):
    input_dir = options["input_dir"]
    output_root = options.get("output") or DEFAULT_LIBRARY_ROOT
    fmt = options.get("format", "parquet") or "parquet"
    wanted_types_opt = [t for t in (options.get("general_types", "") or "").split(",") if t]
    wanted_types = {_general_type_id(t) for t in wanted_types_opt} if wanted_types_opt else None
    stream_batch_size = int(options.get("stream_batch_size", "2000") or "2000")
    force = flags["f"]
    keep_going = flags["k"]

    catalogues_dir = os.path.join(input_dir, "catalogues")
    data_root = os.path.join(input_dir, "data")
    if not os.path.isdir(catalogues_dir) or not os.path.isdir(data_root):
        gs.fatal(
            f"{catalogues_dir} and/or {data_root} not found -- input_dir "
            "should be the root of a RELAB database download (containing "
            "catalogues/ and data/)."
        )

    if fmt == "parquet":
        _require_pyarrow()
    include_geometry = fmt == "parquet" and _has_shapely()

    gs.message("Loading RELAB catalogues (Sample_Catalogue, PI_Address, MeasurementTypes)…")
    sample_catalogue = load_sample_catalogue(catalogues_dir)
    pi_address = load_pi_address(catalogues_dir)
    measurement_types = load_measurement_types(catalogues_dir)
    gs.verbose(f"{len(sample_catalogue)} samples in Sample_Catalogue.")

    gs.message("Scanning Spectra_Catalogue…")
    groups = list_spectra_by_category(catalogues_dir, sample_catalogue, wanted_types)
    total_spectra = sum(len(v) for v in groups.values())
    gs.message(f"Found {total_spectra} spectra across {len(groups)} category/categories.")

    os.makedirs(output_root, exist_ok=True)
    manifest = load_manifest(output_root)

    n_datasets_written = 0
    n_records_written = 0
    n_datasets_skipped = 0

    dataset_ids = sorted(groups)
    for i, dataset_id in enumerate(dataset_ids):
        gs.percent(i, len(dataset_ids), 2)
        entries = groups[dataset_id]
        expected = len(entries)
        if expected == 0:
            continue

        key = manifest_key(dataset_id)
        prev_entry = manifest.get(key, {})
        prev_expected = prev_entry.get("expected_total", prev_entry.get("n_records", 0))
        if not force and prev_expected and prev_expected >= expected:
            gs.verbose(f"Skipping '{dataset_id}': already ingested "
                      f"({prev_entry.get('n_records', 0)} of {prev_expected} "
                      "records). Use -f to force re-ingestion.")
            n_datasets_skipped += 1
            continue

        batches = iter_row_batches(dataset_id, entries, data_root, sample_catalogue,
                                    pi_address, measurement_types, stream_batch_size, keep_going)
        if fmt == "parquet":
            out_path, n_rows = write_parquet_dataset_streaming(
                output_root, dataset_id, batches, include_geometry)
        else:
            out_path, n_rows = write_sqlite_dataset_streaming(output_root, batches)

        if n_rows == 0:
            gs.warning(f"Category '{dataset_id}' yielded no usable spectra; skipped.")
            continue

        manifest[key] = {
            "dataset_title": entries[0]["dataset_title"],
            "n_records": n_rows,
            "expected_total": expected,
            "last_updated": datetime.datetime.now().isoformat(),
            "path": out_path,
        }
        save_manifest(output_root, manifest)
        n_datasets_written += 1
        n_records_written += n_rows
        gs.verbose(f"Wrote {n_rows} record(s) for '{dataset_id}' → {out_path}")

    gs.percent(len(dataset_ids), len(dataset_ids), 2)

    gs.message(
        f"Done: {n_datasets_written} categor(y/ies) ingested ({n_records_written} spectra), "
        f"{n_datasets_skipped} already up to date, "
        f"library at {output_root} (format={fmt})."
    )


if __name__ == "__main__":
    options, flags = gs.parser()
    sys.exit(main(options, flags))
