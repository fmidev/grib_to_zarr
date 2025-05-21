import yaml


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
                levels = dim["values"]
            if dim["cf"]["axis"] == "T":
                steps = dim["values"]

        level_idx = 0
        for level in levels:
            step_idx = 0
            for step in steps:
                current_field = field["grib2"].copy()
                current_field["level"] = level
                current_field["level_idx"] = level_idx
                current_field["name"] = field["name"]
                current_field["step"] = step
                current_field["step_idx"] = step_idx
                key = hash(tuple([current_field[key] for key in cfg["keys"]]))
                fields_dict[key] = current_field
                step_idx += 1

            level_idx += 1

    for geometry in cfg["geometries"]:
        geometry = next(iter(geometry.values()))
        cfg["variables"].append({"name"  : geometry["name"],
                                 "cf"    : geometry["cf"]["crs"],
                                 "values": 0,
                                 "dims"  : []})

    return cfg, fields_dict
