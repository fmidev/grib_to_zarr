import sys
import yaml
import time
import os
import argparse
import multiprocessing as mp
from pathlib import Path
from datetime import datetime
from copy import deepcopy

import zarr
import numpy as np
import xarray as xr
import dask.array as da
import eccodes as ecc

from grib_to_zarr.config import parse_config

# TODO move this to configuration
shape = (1, 65, 1069, 949)
chunks = (1, 65, 268, 317)  # Chunking along x and y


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


def parse_grib(gribfile, ds, field_dict, compute=False):
    with open(gribfile, "rb") as file:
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


def load_step(q, t):
    # TODO get steps from config
    for step in range(12):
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
            f"{dataset}/{t.strftime('%Y%m%d%H%M')}/fc{t.strftime('%Y%m%d%H')}+{step:03d}grib2_mbr000"
        )
        print(f"loading data from {gribfile}")
        while not gribfile.is_file():
            time.sleep(3)

        parse_grib(gribfile, ds, vardict)
        q.put(ds)


def write_step(q):
    # TODO get steps from config
    for step in range(12):
        ds = q.get()
        try:
            ds.to_zarr(
                store=f"s3://{s3_bucket}/{s3_path}",
                mode="w-",
                zarr_format=2,
                storage_options={"client_kwargs": {"endpoint_url": s3_url}},
            )
        except FileExistsError:
            print(f"append to {s3_path}")
            ds.to_zarr(
                store=f"s3://{s3_bucket}/{s3_path}",
                mode="a-",
                append_dim="time",
                zarr_format=2,
                storage_options={"client_kwargs": {"endpoint_url": s3_url}},
            )
        except Exception as e:
            print(e)


def main():
    parser = argparse.ArgumentParser(
        description="Fetch command line arguments: year, month, step, stationfile, paramfile"
    )
    parser.add_argument(
        "--atime", type=str, required=True, help="Analysis time in %Y%m%d%H%M format"
    )
    parser.add_argument(
        "--bucket", type=str, required=True, help="S3 bucket to write to"
    )
    parser.add_argument(
        "--output", type=str, required=True, help="Zarr output filename"
    )
    parser.add_argument("--config", type=str, required=True, help="configuration file")

    try:
        args = parser.parse_args()
    except:
        parser.print_help()

    s3_bucket = args.bucket
    s3_path = args.output
    s3_url = os.environ["S3_HOST"]

    dataset = os.environ["DATASET"]

    config, vardict = parse_config(args.config)

    t = datetime.strptime(args.atime, "%Y%m%d%H%M")

    q = mp.Queue()
    loader = mp.Process(
        target=load_step,
        args=(
            q,
            t,
        ),
    )
    writer = mp.Process(target=write_step, args=(q,))

    loader.start()
    writer.start()
    writer.join()
    loader.join()


if __name__ == "__main__":
    main()
