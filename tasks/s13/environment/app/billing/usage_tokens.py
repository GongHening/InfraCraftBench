# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Token counting for billing, shared with the Python SDK.

The router reports the conversation and the answer text; billing counts them with the same
tokenizer and chat format the SDK uses for its estimates, so a customer can reproduce every charge
from their own logs.
"""
import os
import sys
from pathlib import Path

_SDK = os.environ.get("HALYARD_SDK_PATH") or str(Path(__file__).resolve().parent.parent / "lib" / "python")
if _SDK not in sys.path:
    sys.path.insert(0, _SDK)

from halyard import templates  # noqa: E402
from halyard.tokenizer import load_default  # noqa: E402


def prompt_tokens(messages):
    count, _template = templates.count_prompt_tokens(load_default(), messages)
    return count


def completion_tokens(text, finish_reason):
    tokens = len(load_default().encode(text))
    # A natural stop ends with the end-of-sequence token, which has no text.
    if finish_reason == "stop":
        tokens += 1
    return tokens
