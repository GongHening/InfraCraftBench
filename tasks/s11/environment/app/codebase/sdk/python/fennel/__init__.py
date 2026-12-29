# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Python client for the Fennel chat completion API (interfaces/fennel-api.md)."""
from ._client import ChatCompletion, ChatStream, Client
from ._errors import APIError, ConnectionFailed, FennelError, StreamError, Timeout

__version__ = "2.2.1"
__all__ = ["Client", "ChatCompletion", "ChatStream", "FennelError", "APIError", "ConnectionFailed",
           "StreamError", "Timeout", "__version__"]
