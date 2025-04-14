# Grib to zarr

Conver grib files to zarr

## Features

## Documentation

## Requirements

## Install

### Locally for development

    python3 -m venv venv && source venv/bin/activate
    pip install -e .

### Locally for development (with dev dependencies)

    pip install -e . ".[dev]"

    # After which you can format with
    black .

## Run

    grib_to_zarr --atime <analysis time> --bucket <S3 bucket to write to> --output <zarr output filename> --config <configuration file>
