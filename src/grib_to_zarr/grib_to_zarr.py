import sys
import yaml
import time
import os
import re
import argparse
import multiprocessing as mp
from pathlib import Path
from datetime import datetime
from typing import TypeAlias

import zarr
import numpy as np
import xarray as xr
import dask.array as da
import eccodes as ecc
import fsspec
import numcodecs
from tqdm import tqdm
from gribapi.errors import GribInternalError

from grib_to_zarr.config import parse_config

# TODO move this to configuration
shape = (1, 65, 1069, 949)
chunks = (1, 65, 268, 317)  # Chunking along x and y


Configuration: TypeAlias = tuple[dict, dict]


class FileStore:
    def __init__(self, uri: str, storage_options: dict | None = None):
        self.uri = uri
        self.storage_options = storage_options or {}
        self.protocol = fsspec.utils.get_protocol(uri)
        self.path = uri.split("://", 1)[1]


class InputStore(FileStore):
    def __init__(self, uri: str, storage_options: dict | None = None):
        super().__init__(uri, storage_options)
        if self.protocol == "s3":
            self.storage_options.setdefault("use_listings_cache", False)
            self.storage_options.setdefault("asynchronous", False)

        self.store = fsspec.filesystem(self.protocol, **self.storage_options)


class OutputStore(FileStore):
    def __init__(self, uri: str, storage_options: dict | None = None):
        super().__init__(uri, storage_options)

        if self.protocol == "s3":
            self.storage_options.setdefault("asynchronous", True)

        if self.protocol == "file":
            self.store = zarr.storage.LocalStore(f"/{self.path}")
        else:
            fs = fsspec.filesystem(self.protocol, **self.storage_options)
            self.store = zarr.storage.FsspecStore(fs, path=self.path)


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


def grib_new_from_stream(stream):
    """
    GRIB message structure looks like this (ref. https://codes.ecmwf.int/grib/format/grib2/sections/0/):

    Octets  Key             Type        Content
    1-4 	identifier 	    ascii 	    "GRIB" (coded according to the International Alphabet No. 5.)
    5-6 	reserved 	    unsigned 	Reserved
    7 	    discipline 	    codetable 	Discipline - GRIB Master Table Number (see Code Table 0.0)
    8 	    editionNumber 	unsigned 	GRIB Edition Number (currently 2)
    9-16 	totalLength 	unsigned 	Total length of GRIB message in octets (including Section 0)

    ... message body ...

    -> find header, check the edition, read length of the message and pass the message to codes_new_from_message.
    """

    buffer = b""
    while True:
        chunk = stream.read(4096)
        if not chunk:
            break
        buffer += chunk

        while True:
            start = buffer.find(b"GRIB")

            # Get the next chunk to the buffer
            if start == -1:
                break

            # Not enough data to read the edition
            if len(buffer) < start + 8:
                break

            # Read message edition (in GRIB1 and GRIB2, octet 8)
            edition = buffer[start + 7]
            if edition != 2:
                # Skip GRIB1 (by forcing to find the next GRIB identifier)
                buffer = buffer[start + 4:]
                continue

            # Not enough data to read the length
            if len(buffer) < start + 16:
                break

            # Read message length (in GRIB2, octets 9-16)
            total_length = int.from_bytes(
                buffer[start + 8 : start + 16], byteorder="big"
            )

            # Not enough data for the full message yet
            if len(buffer) < start + total_length:
                break

            try:
                message = ecc.codes_new_from_message(buffer[start : start + total_length])
                yield message
            except GribInternalError as err:
                # log error and skip to the next message
                print(err)

            # Remove processed message
            buffer = buffer[start + total_length :]


def parse_grib(file: str, ds: xr.Dataset, field_dict: dict, config, compute=False):
    for gid in grib_new_from_stream(file):
        m = grib_message(gid)
        if m.gid == None:
            break
        if (h := m.hash(config["keys"])) in field_dict.keys():
            cfg = field_dict[h]
            ds[cfg["name"]][0, cfg["level_idx"], :, :] = ecc.codes_get_values(
                m.gid
            ).reshape(
                [ecc.codes_get_long(m.gid, "Ny"), ecc.codes_get_long(m.gid, "Nx")]
            )

    if compute:
        ds.compute()


def load_step(q: mp.queues.Queue, t: datetime, store: FileStore, c: Configuration):

    config, vardict = c

    for step in tqdm(
        config["coordinates"][5]["step"]["values"],
        desc="Load grib files",
        unit="step",
        position=0,
        leave=True,
    ):
        # TODO clean up the variable construction, probably offload it to a function that creates the DataArray, also shape and chunks should be set from config information

        ds = xr.Dataset(
            {
                var["name"]: xr.DataArray(
                    data=da.zeros(shape, chunks=chunks, dtype="float32"),
                    dims=var["dims"],
                    coords={
                        x["name"]: xr.DataArray(
                            x["values"],
                            dims=x["name"],
                            attrs=x["cf"],
                        )
                        for x in var["geometry"]["cf"]["coords"]
                    }
                    | {
                        var["time"]["name"]: xr.DataArray(
                            [step], dims=var["time"]["name"], attrs=var["time"]["cf"]
                        )
                    }
                    | {
                        var["levels"]["name"]: xr.DataArray(
                            var["levels"]["values"],
                            dims=var["levels"]["name"],
                            attrs=var["levels"]["cf"],
                        )
                    },
                    attrs=var["cf"],
                )
                for var in config["variables"]
            }
        )

        # Allow to set a regex pattern to define what files belong to the step
        pattern = re.compile(config["I/O"]["regex"].format(step=step, t=t))

        # Get the content of input storage
        dir_content = store.store.ls(f"{store.path}/", detail=False)

        while not [item for item in dir_content if pattern.search(item)]:
            print("sleep")
            time.sleep(3)

        for filename in [item for item in dir_content if pattern.search(item)]:
            with store.store.open(filename, "rb") as file:
                parse_grib(file, ds, vardict, config)

        q.put(ds)


def write_step(q: mp.queues.Queue, store: FileStore, c: Configuration):
    compressor = numcodecs.Blosc(
        cname="zstd", clevel=5, shuffle=numcodecs.Blosc.SHUFFLE
    )

    config, _ = c

    for step in tqdm(
        # TODO find unlimited dimension from coordinates from keyword "unlimited" and use that one here.
        config["coordinates"][5]["step"]["values"],
        desc="Writing to Zarr",
        unit="step",
        position=1,
        leave=True,
    ):
        ds = q.get()
        try:
            ds.to_zarr(
                store=store.store,
                mode="w-",
                encoding={var: {"compressor": compressor} for var in ds.data_vars},
                zarr_format=2,
            )
        except FileExistsError:
            ds.to_zarr(
                store=store.store,
                mode="a-",
                append_dim="time",
                zarr_format=2,
            )
        except Exception as e:
            print(e)


def main():

    # Ensures fork-safe multiprocessing
    mp.set_start_method("spawn", force=True)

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

    t = datetime.strptime(args.atime, "%Y%m%d%H%M")

    q = mp.Queue()

    storage_options = {"client_kwargs": {"endpoint_url": os.environ["S3_HOST"]}}
    input_store = InputStore(args.input, storage_options=storage_options)
    output_store = OutputStore(args.output, storage_options=storage_options)

    loader = mp.Process(
        target=load_step,
        args=(q, t, input_store, parse_config(args.config)),
    )

    writer = mp.Process(
        target=write_step,
        args=(q, output_store, parse_config(args.config)),
    )

    loader.start()
    writer.start()
    writer.join()
    loader.join()


if __name__ == "__main__":
    main()
