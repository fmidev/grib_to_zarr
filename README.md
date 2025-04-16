# Grib to zarr

Convert grib files to zarr

## Features

   Read a set of grib files from fsspec compatible uri and convert them to a single zarr file specified in fsspec compatible uri.

## Requirements

   Install the file backend which is needed for reading/writing data. By default there is s3fs specified in the dependencies.

## Install

### Locally for development

    python3 -m venv venv && source venv/bin/activate
    pip install -e .

### Locally for development (with dev dependencies)

    pip install -e . ".[dev]"

    # After which you can format with
    black .

## Run

    grib_to_zarr  --atime 202504161400 --input file:///local/path/to/gribfiles --output s3://bucket/path/out.zarr --config src/configs/example_configuration.yaml

