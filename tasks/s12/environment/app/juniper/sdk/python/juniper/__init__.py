# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Python client of the Juniper inference API."""
from .client import ChatResult, Client
from .errors import JuniperError

__all__ = ["ChatResult", "Client", "JuniperError"]
__version__ = "1.4.0"
