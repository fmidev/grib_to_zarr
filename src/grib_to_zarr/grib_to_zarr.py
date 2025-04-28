import sys
import yaml
import time
import os
import re
import argparse
import multiprocessing as mp
from pathlib import Path
from datetime import datetime
from typing import Tuple

import zarr
import numpy as np
import xarray as xr
import dask.array as da
import eccodes as ecc
import fsspec
import numcodecs
from tqdm import tqdm

from grib_to_zarr.config import parse_config

# TODO move this to configuration
shape = (1, 65, 1069, 949)
chunks = (1, 65, 268, 317)  # Chunking along x and y

Store = Tuple[fsspec.AbstractFileSystem, str]


class grib_message:
    """
    Class to wrap grib message to release memory through the destructor
    """

    def __init__(self, gid: int):
        self.gid = gid

    def __del__(self):
        if not self.gid == None:
            ecc.codes_release(self.gid)

    def hash(self, keys: str):
        """
        Function to quickly check if message matches given keys
        """
        values = []
        for key in keys:
            try:
                values.append(ecc.codes_get_long(self.gid, key))
            except:
                print("key does not exist: ", key)
        return hash(tuple(values))


def parse_grib(file: str, ds: xr.Dataset, field_dict: dict, compute=False):
    while True:
        m = grib_message(ecc.codes_grib_new_from_file(file))
        if m.gid == None:
            break
        if (h := m.hash(config["keys"])) in field_dict.keys():
            cfg = field_dict[h]
            ds[cfg["name"]][0, cfg["level_idx"], :, :] = ecc.codes_get_values(
                m.gid
            ).reshape([ecc.codes_get_long(m.gid,'Ny'), ecc.codes_get_long(m.gid,'Nx')])

    if compute:
        ds.compute()


def load_step(q: mp.queues.Queue, t: datetime, store: Store):
    for step in tqdm(
        config["coordinates"][5]["step"]["values"], desc="Load grib files", unit="step", position=0, leave=True
    ):
        # TODO clean up the variable construction, probably offload it to a function that creates the DataArray, also shape and chunks should be set from config information

        ds = xr.Dataset(
            {
                var["name"]: xr.DataArray(
                    data=da.zeros(shape, chunks=chunks, dtype="float32"),
                    dims=var["dims"],
                    coords={
                            x['name']: xr.DataArray(
                            x["values"],
                            dims=x['name'],
                            attrs=x['cf'],
                        )
                        for x in var["geometry"]["cf"]["coords"]
                        } | 
                        {var["time"]["name"]: xr.DataArray([step],dims=var["time"]["name"],attrs=var["time"]["cf"])} |
                        {var['levels']['name']: xr.DataArray(var['levels']['values'],dims=var['levels']['name'],attrs=var['levels']['cf'])},
                    attrs=var["cf"],
                )
                for var in config["variables"]
            }
        )

        # Allow to set a regex pattern to define what files belong to the step
        indir = Path(f"{store[1]}/")
        pattern = re.compile(config["I/O"]["regex"].format(step=step,t=t))

        while not [item for item in indir.iterdir() if pattern.search(item.name)]:
            print("sleep")
            time.sleep(3)

        for filename in [item for item in indir.iterdir() if pattern.search(item.name)]:
            with store[0].open(filename, "rb") as file:
                parse_grib(file, ds, vardict)

        q.put(ds)


def write_step(q: mp.queues.Queue, store: zarr.storage.FsspecStore):
    compressor = numcodecs.Blosc(cname="zstd", clevel=5, shuffle=numcodecs.Blosc.SHUFFLE)
    for step in tqdm(
        # TODO find unlimited dimension from coordinates from keyword "unlimited" and use that one here.
        config["coordinates"][5]["step"]["values"], desc="Writing to Zarr", unit="step", position=1, leave=True
    ):
        ds = q.get()
        try:
            ds.to_zarr(store=store, 
                    mode="w-",
                    encoding={var: {"compressor": compressor} for var in ds.data_vars},
                    zarr_format=2)
        except FileExistsError:
            ds.to_zarr(
                store=store,
                mode="a-",
                append_dim="time",
                zarr_format=2,
            )
        except Exception as e:
            print(e)


def get_output_store(
    uri: str, storage_options: dict = None
) -> zarr.storage.FsspecStore:
    """Get file interface from fsspec -compatible URI. This is for writing to zarr format. Tested on s3 and local filesystem."""

    protocol = fsspec.utils.get_protocol(uri)
    path = uri.split("://", 1)[1]
    storage_options = storage_options or {}

    # Protocol-specific defaults
    if protocol == "s3":
        storage_options.setdefault(
            "client_kwargs", {"endpoint_url": os.environ["S3_HOST"]}
        )
        storage_options.setdefault("asynchronous", True)

    if protocol == "file":
        return zarr.storage.LocalStore(f"/{path}")

    return zarr.storage.FsspecStore(
        fsspec.filesystem(protocol, **storage_options), path=path
    )


def get_input_store(uri: str, storage_options: dict = None) -> Store:
    """Get fsspec filessystem. This is for reading data. Tested on local filesystem."""
    fs, path_in_fs = fsspec.core.url_to_fs(uri, anon=True)
    return (fs, path_in_fs)


def main():
    parser = argparse.ArgumentParser(
        description="Fetch command line arguments: year, month, step, stationfile, paramfile"
    )
    parser.add_argument(
        "--atime", type=str, required=True, help="Analysis time in %Y%m%d%H%M format"
    )
    parser.add_argument(
        "--input",
        type=str,
        required=True,
        help="Path to the input data. Any fsspec -compatible URI.",
    )
    parser.add_argument(
        "--output",
        type=str,
        required=True,
        help="Path to the output data. Any fsspec -compatible URI.",
    )
    parser.add_argument("--config", type=str, required=True, help="configuration file")

    try:
        args = parser.parse_args()
    except:
        parser.print_help()

    global config, vardict
    config, vardict = parse_config(args.config)
    print(len(vardict))

    t = datetime.strptime(args.atime, "%Y%m%d%H%M")

    q = mp.Queue()

    loader = mp.Process(
        target=load_step,
        args=(q, t, get_input_store(args.input)),
    )

    writer = mp.Process(
        target=write_step,
        args=(q, get_output_store(args.output)),
    )

    loader.start()
    writer.start()
    writer.join()
    loader.join()


if __name__ == "__main__":
    main()
