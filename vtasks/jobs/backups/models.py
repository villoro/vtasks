from functools import cache

from pydantic import BaseModel
from pydantic import field_validator

from vtasks.common.dropbox import get_vdropbox
from vtasks.common.logs import get_logger
from vtasks.common.mega import Mega

PROVIDERS = ("dropbox", "mega")


def split_location(location):
    """Split 'provider:path' (like 'dropbox:/Casa/file.kdbx') into (provider, path)"""

    provider, separator, path = location.partition(":")
    if not separator or provider not in PROVIDERS:
        raise ValueError(
            f"{location=} must start with one of {PROVIDERS} (like 'dropbox:/path')"
        )

    return provider, path


@cache
def get_mega():
    """Log in to MEGA only once and only if needed"""
    return Mega()


def read_file(location):
    provider, path = split_location(location)
    get_logger().info(f"Reading {path=} from {provider=}")

    if provider == "dropbox":
        return get_vdropbox().read_file(path, as_binary=True)

    return get_mega().read_file(path)


def write_file(data, location):
    provider, path = split_location(location)

    if provider == "mega":
        raise NotImplementedError(f"Writing to MEGA is not supported ({path=})")

    get_logger().info(f"Writing {path=} to {provider=} ({len(data) / 1024:.1f} KB)")
    get_vdropbox().write_file(data, path, as_binary=True)


class CopyTask(BaseModel):
    """Copy a file between providers. Locations are like 'mega:KeePass/a.kdbx' or 'dropbox:/Casa/a.kdbx'"""

    origin: str
    destination: str

    @field_validator("origin", "destination")
    @classmethod
    def check_provider(cls, value):
        split_location(value)
        return value

    @field_validator("destination")
    @classmethod
    def check_destination_is_writable(cls, value):
        if split_location(value)[0] == "mega":
            raise ValueError(f"Writing to MEGA is not supported ({value=})")
        return value

    def copy(self):
        write_file(read_file(self.origin), self.destination)


class BackupTask(BaseModel):
    path: str
    regex: str
