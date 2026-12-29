# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Chat rendering for client-side token counts.

The SDK counts prompt tokens with the sim-7b chat format (BOS, ROLE content END per message,
ASSISTANT). Counts are used for request budgeting in applications and by the billing service.
"""
from .tokenizer import ASSISTANT, BOS, END, SYSTEM, USER

ROLES = {"system": SYSTEM, "user": USER, "assistant": ASSISTANT}
TEMPLATE = "hy-chat/1"


def render(tokenizer, messages):
    out = [BOS]
    for message in messages:
        role = message.get("role")
        if role not in ROLES:
            raise ValueError("unsupported role: %r" % (role,))
        out.append(ROLES[role])
        out.extend(tokenizer.encode(message.get("content", "")))
        out.append(END)
    out.append(ASSISTANT)
    return out


def count_prompt_tokens(tokenizer, messages, release=None):
    """Returns (prompt_tokens, template). The release only selects the model family."""
    return len(render(tokenizer, messages)), TEMPLATE
