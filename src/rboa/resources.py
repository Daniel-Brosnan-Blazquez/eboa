"""Resource locations for rboa."""

from eboa.common.resources import resource_path


def config_path(filename):
    return resource_path("rboa", "config", filename, package="eboa")


def schema_path(filename):
    return resource_path("rboa", "schemas", filename, package="eboa")
