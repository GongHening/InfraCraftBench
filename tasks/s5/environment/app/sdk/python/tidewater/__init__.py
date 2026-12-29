# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Tidewater Python SDK."""
from .client import CHUNK_SIZE, Client, PutResult, TideError
from ._crc32c import crc32c

__all__ = ["CHUNK_SIZE", "Client", "PutResult", "TideError", "crc32c"]
__version__ = "1.4.2"
