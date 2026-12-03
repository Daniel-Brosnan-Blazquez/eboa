#!/usr/bin/env python3
"""
Script for initializing EBOA environment (engine)

Written by Daniel Brosnan Blázquez

module eboa
"""
# Import python utilities
import argparse
from eboa.common.commands import execute_command
import os
from importlib.resources import files

# Import auxiliary functions
from eboa.datamodel.functions import read_configuration

config = read_configuration()

db_configuration = config["DDBB_CONFIGURATION"]
DEFAULT_DATAMODEL_PATH = "/datamodel/eboa_data_model.sql"
PACKAGE_DATAMODEL_PATH = str(files("eboa.datamodel").joinpath("eboa_data_model.sql"))


def resolve_datamodel_path(datamodel_path=None):
    """Use an explicit SQL model, the packaged model, or the Docker default."""
    if datamodel_path is not None:
        if os.path.isfile(datamodel_path):
            return datamodel_path
        print("The specified path to the datamodel file {} does not exist".format(datamodel_path))
        raise SystemExit(-1)

    for candidate in (PACKAGE_DATAMODEL_PATH, DEFAULT_DATAMODEL_PATH):
        if os.path.isfile(candidate):
            return candidate

    print(
        "Neither the package datamodel file {} nor the default datamodel file {} exists".format(
            PACKAGE_DATAMODEL_PATH, DEFAULT_DATAMODEL_PATH
        )
    )
    raise SystemExit(-1)


def init(datamodel_path = None):
    datamodel_path = resolve_datamodel_path(datamodel_path)

    datatabse_address = db_configuration["host"]
    datatabse_port = db_configuration["port"]

    command = "eboa_init_ddbb.sh -h {} -p {} -f {}".format(datatabse_address, datatabse_port, datamodel_path)
    print("The EBOA database is going to be initialize using the datamodel SQL file {}...".format(datamodel_path))
    execute_command(command, "The EBOA database has been initialized successfully :-)")
    
def main():

    args_parser = argparse.ArgumentParser(description="Initialize EBOA environment (Scheduler).")
    args_parser.add_argument("-f", dest="datamodel_path", type=str, nargs=1,
                             help="path to the datamodel", required=False)
    args_parser.add_argument("-y", "--accept_everything",
                             help="Accept by default every request (Be careful when using this because it will drop all the data without requesting any confirmation)", action="store_true")

    args = args_parser.parse_args()

    if not args.accept_everything:
        continue_flag = input("\n" +
                              "Welcome to the EBOA initializer (Engine) :-)\n" +
                              "You are about to initialize the DDBB of the engine.\n" +
                              "This operation will erase all the information stored related to the engine, would you still want to continue? [Ny]")

        if continue_flag != "y":
            print("No worries! The initialization is going to be aborted :-)")
            exit(0)
        # end if
    # end if

    datamodel_path = None
    if args.datamodel_path != None:
        datamodel_path = args.datamodel_path[0]
    # end if

    # Initialize DDBB
    init(datamodel_path)
    
    exit(0)
    
if __name__ == "__main__":

    main()

