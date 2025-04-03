import yaml
import time
import zarr
import os
import argparse
import xarray as xr
import dask.array as da
import eccodes as ecc
import numpy as np
import multiprocessing as mp
from pathlib import Path
from datetime import datetime

#TODO move this to configuration
# Define dimensions
dims = ('time', 'level', 'y', 'x')
shape = (1, 65, 1069, 949)
chunks = (1, 65, 268, 317)  # Chunking along x and y

def parse_config(filename):
    """
    TODO description
    """
    with open(filename, 'r') as f:
        cfg = yaml.safe_load(f)

    #evaluate python code in configuration
    for level in cfg['levels']:
        key = list(level.keys()).pop()
        if type(level[key]['values']) == str:
            level[key]['values'] = eval(level[key]['values'])

    if type(cfg['time']['steps']) == str:
        cfg['time']['steps'] = eval(cfg['time']['steps'])

    #create a dictionary of fields to fetch
    fields_dict = dict()
    for field in cfg['variables']:
        level_idx = 0
        for level in field["levels"]["values"]:
            current_field = field["grib2"].copy()
            current_field["level"] = level
            current_field["level_idx"] = level_idx
            current_field["name"] = field["name"]
            key = hash(tuple([current_field[key] for key in cfg["keys"]]))
            fields_dict[key] = current_field

            level_idx += 1

    return cfg, fields_dict

class grib_message:
    """
    Class to wrap grib message to release memory through the destructor
    """
    def __init__(self,gid):
        self.gid = gid

    def __del__(self):
        if not self.gid == None:
            ecc.codes_release(self.gid)

    def hash(self,keys):
        """
        Function to quickly check if message matches given keys
        """
        values = []
        for key in keys:
            try:
                values.append(ecc.codes_get_long(self.gid,key))
            except:
                print("key does not exist: ",key)
        return hash(tuple(values))

def parse_grib(gribfile,ds,field_dict,compute=False):
    with open(gribfile, 'rb') as file:
        while True:
            m = grib_message(ecc.codes_grib_new_from_file(file))
            if m.gid == None:
                break
            if (h := m.hash(config["keys"])) in field_dict.keys():
                cfg = field_dict[h]
                #TODO shape is hardcoded for now, make configurable in the future
                ds[cfg['name']][0,cfg["level_idx"],:,:] = ecc.codes_get_values(m.gid).reshape([1069,949])

    if compute:
        ds.compute()

def load_step(q,t):
    #TODO get steps from config
    #TODO add coords and other metadata
    for step in range(12):
        ds = xr.Dataset({var['name'] : (dims,da.zeros(shape,chunks=chunks,dtype='float32')) for var in config['variables']})
        gribfile = Path(f"{dataset}/{t.strftime('%Y%m%d%H%M')}/fc{t.strftime('%Y%m%d%H')}+{step:03d}grib2_mbr000")
        print(f"loading data from {gribfile}")
        while not gribfile.is_file():
            time.sleep(3)

        parse_grib(gribfile,ds,vardict)
        q.put(ds)

def write_step(q):
    #TODO get steps from config
    for step in range(12):
        ds = q.get()
        try:
            ds.to_zarr(store=f"s3://{s3_bucket}/{s3_path}",mode="w-",zarr_format=2,storage_options={"client_kwargs":{"endpoint_url": s3_url}})
        except FileExistsError:
            print(f"append to {s3_path}")
            ds.to_zarr(store=f"s3://{s3_bucket}/{s3_path}",mode="a-",append_dim="time",zarr_format=2,storage_options={"client_kwargs":{"endpoint_url": s3_url}})
        except:
            print("unexpected error")

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description="Fetch command line arguments: year, month, step, stationfile, paramfile")
    parser.add_argument("--atime", type=str, help="Analysis time in %Y%m%d%H%M format")
    parser.add_argument("--bucket", type=str, help="S3 bucket to write to")
    parser.add_argument("--output", type=str, help="Zarr output filename")
    parser.add_argument("--config", type=str, help="configuration file")

    args = parser.parse_args()
    
    s3_bucket = args.bucket
    s3_path = args.output
    s3_url = os.environ["S3_HOST"]

    dataset = os.environ["DATASET"]

    config,vardict = parse_config(args.config)
    t = datetime.strptime(args.atime,"%Y%m%d%H%M")

    q = mp.Queue()
    loader = mp.Process(target=load_step,args=(q,t,))
    writer = mp.Process(target=write_step,args=(q,))

    loader.start()
    writer.start()
    writer.join()
    loader.join()

