import yaml


def parse_config(filename):
    """
    TODO description
    """
    with open(filename, "r") as f:
        cfg = yaml.safe_load(f)

    # evaluate python code in configuration
    for level in cfg["levels"]:
        key = list(level.keys()).pop()
        if type(level[key]["values"]) == str:
            level[key]["values"] = eval(level[key]["values"])

    if type(cfg["time"]["steps"]) == str:
        cfg["time"]["steps"] = eval(cfg["time"]["steps"])

    # create a dictionary of fields to fetch
    fields_dict = dict()
    for field in cfg["variables"]:
        level_idx = 0
        for level in field["levels"]["values"]:
            current_field = field["grib2"].copy()
            current_field["level"] = level
            current_field["level_idx"] = level_idx
            current_field["name"] = field["name"]
            key = hash(tuple([current_field[key] for key in cfg["keys"]]))
            fields_dict[key] = current_field

            level_idx += 1

    for geom in cfg["geometries"]:
        g = list(geom.values())[0]
        for coordinate in g["cf"]["coords"]:
            c = list(coordinate.values())[0]
            if type(c["values"]) == str:
                c["values"] = eval(c["values"])

    return cfg, fields_dict
