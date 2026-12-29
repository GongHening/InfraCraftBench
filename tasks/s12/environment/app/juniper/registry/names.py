# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Adapter naming rules of the registry.

Adapter names double as SimAccel adapter identifiers (``lora_id``), so they follow the device's
name grammar: at most 31 bytes, lower case. A version is a positive integer; the device release of
version ``n`` of adapter ``name`` is ``name-v<n>``.
"""
import re

ADAPTER_NAME = re.compile(r"^[a-z0-9][a-z0-9-]{0,30}$")
BASE_MODELS = ("sim-7b-v1",)


def valid_name(name):
    return isinstance(name, str) and ADAPTER_NAME.match(name) is not None


def valid_version(version):
    return isinstance(version, int) and not isinstance(version, bool) and 0 < version < 1000000


def release_for(name, version):
    """Device release of an adapter version."""
    return "%s-v%d" % (name, version)


def split_release(release):
    """(lora_id, version) of a device release: cut at the last hyphen."""
    lora_id, _, version = release.rpartition("-")
    if not lora_id or not version:
        raise ValueError("malformed release: %r" % release)
    return lora_id, version
