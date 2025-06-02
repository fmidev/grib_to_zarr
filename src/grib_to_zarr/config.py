import yaml
import pyproj 
import numpy as np

def latlon(geometry):
    # Fetch Projection
    crs = pyproj.CRS.from_cf(geometry["cf"]["crs"])

    # Build coordinate transform
    proj = pyproj.Proj.from_crs(crs, 4326, always_xy=True)

    # TODO have to make sure that X and Y are in correct order. Use axis attribute to figure out the correct coords.
    # create grid
    X,Y = np.meshgrid(geometry["cf"]["coords"][1]["values"],geometry["cf"]["coords"][0]["values"])

    # compute grid
    LON, LAT = proj.transform(X,Y)
    
    return LAT.tolist(), LON.tolist()

def parse_config(filename):
    """
    TODO description
    """
    with open(filename, "r") as f:
        cfg = yaml.safe_load(f)

    # evaluate python code in configuration
    for coordinate in cfg["coordinates"]:
        key = list(coordinate.keys()).pop()
        if type(coordinate[key]["values"]) == str:
            coordinate[key]["values"] = eval(coordinate[key]["values"])

    # create a dictionary of fields to fetch
    fields_dict = dict()
    for field in cfg["variables"]:
        field["cf"]["grid_mapping"] = field["geometry"]["name"]
        # find vertical coordinate
        for dim in field["dims"]:
            if dim["cf"]["axis"] == "Z":
                levels = dim
            if dim["cf"]["axis"] == "T":
                steps = dim["values"]

        level_idx = 0
        for level in levels["values"]:
            step_idx = 0
            for step in steps:
                current_field = field["grib2"].copy() | levels["grib2"].copy()
                current_field["level"] = level
                current_field["level_idx"] = level_idx
                current_field["name"] = field["name"]
                current_field["step"] = step
                current_field["step_idx"] = step_idx
                key = hash(tuple([current_field.get(key,"missing") for key in cfg["keys"]]))
                fields_dict[key] = current_field
                step_idx += 1

            level_idx += 1

    for geometry in cfg["geometries"]:
        geometry = next(iter(geometry.values()))
        cfg["variables"].append({"name"  : geometry["name"],
                                 "cf"    : geometry["cf"]["crs"],
                                 "values": 0,
                                 "dims"  : []})
        LAT, LON = latlon(geometry)
        cfg["variables"].append({"name" : "latitude",
                                 "cf"   : { "standard_name" : "latitude", "units" : "degree_north"},
                                 "values": LAT,
                                 "dims" : geometry["cf"]["coords"]
                                 })

        cfg["variables"].append({"name" : "longitude",
                                 "cf"   : { "standard_name" : "longitude", "units" : "degree_east"},
                                 "values": LON,
                                 "dims" : geometry["cf"]["coords"]
                                 })
    return cfg, fields_dict
