import sys
import yaml
import time
import os
import argparse
import multiprocessing as mp
from pathlib import Path
from datetime import datetime
from copy import deepcopy
from typing import Tuple

import zarr
import numpy as np
import xarray as xr
import dask.array as da
import eccodes as ecc
import fsspec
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

    def __init__(self, gid):
        self.gid = gid

    def __del__(self):
        if not self.gid == None:
            ecc.codes_release(self.gid)

    def hash(self, keys):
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


def parse_grib(file, ds, field_dict, compute=False):
    while True:
        m = grib_message(ecc.codes_grib_new_from_file(file))
        if m.gid == None:
            break
        if (h := m.hash(config["keys"])) in field_dict.keys():
            cfg = field_dict[h]
            # TODO shape is hardcoded for now, make configurable in the future
            ds[cfg["name"]][0, cfg["level_idx"], :, :] = ecc.codes_get_values(
                m.gid
            ).reshape([1069, 949])

    if compute:
        ds.compute()


def load_step(q: mp.queues.Queue, t: datetime, store: Store):
    # TODO get steps from config
    for step in tqdm(
        range(12), desc="Load grib files", unit="step", position=0, leave=True
    ):
        # TODO clean up the variable construction, probably offload it to a function that creates the DataArray, also shape and chunks should be set from config information
        ds = xr.Dataset(
            {
                var["name"]: xr.DataArray(
                    data=da.zeros(shape, chunks=chunks, dtype="float32"),
                    dims=var["dims"],
                    coords={
                        list(x.keys())[0]: xr.DataArray(
                            list(x.values())[0].pop("values"),
                            dims=list(x.keys())[0],
                            attrs=list(x.values())[0],
                        )
                        for x in deepcopy(var["geometry"]["cf"]["coords"])
                    },
                    attrs=var["cf"],
                )
                for var in config["variables"]
            }
        )
        gribfile = Path(
            f"{store[1]}/{t.strftime('%Y%m%d%H%M')}/fc{t.strftime('%Y%m%d%H')}+{step:03d}grib2_mbr005"
        )

        while not gribfile.is_file():
            time.sleep(3)

        with store[0].open(gribfile, "rb") as file:
            parse_grib(file, ds, vardict)

        q.put(ds)


def write_step(q: mp.queues.Queue, store: zarr.storage.FsspecStore):
    # TODO get steps from config
    for step in tqdm(
        range(12), desc="Writing to Zarr", unit="step", position=1, leave=True
    ):
        ds = q.get()
        try:
            ds.to_zarr(store=store, mode="w-", zarr_format=2)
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
