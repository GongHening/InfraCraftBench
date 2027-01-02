# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Private workload inputs shared by the two sides of a paired run."""
import hashlib
import hmac
import os
import random
import secrets


def private_bytes(label, size):
    pair = os.environ.get("ICB_PAIR_SEED")
    if not pair:
        return secrets.token_bytes(size)
    seed = hmac.digest(pair.encode(), f"X5/{label}".encode(), "sha256")
    return hashlib.shake_256(seed).digest(size)


def private_rng(label):
    # Each independent stream gets its own generator so thread scheduling cannot
    # decide which side or client receives a particular private draw.
    return random.Random(private_bytes(label, 32))
