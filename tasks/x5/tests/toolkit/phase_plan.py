"""Draw the ordered phase values from the immutable X5 plan and requested seed."""
from __future__ import annotations

import importlib.util


def draw(plan, generator, family, seed):
    if plan["format"] != "x5-plan-v1" or family not in plan["families"] or seed not in plan["seeds"]:
        raise ValueError("case is absent from the bound X5 plan")
    stream = generator.Stream(seed, "plan/" + family)

    def visit(value, field=()):
        if isinstance(value, dict):
            return {key: visit(entry, (*field, key)) for key, entry in value.items()}
        if isinstance(value, list):
            if len(value) == 2 and all(type(item) is int for item in value):
                low, high = value
                if high < low:
                    raise ValueError("phase range is reversed: " + ".".join(field))
                return low + stream.below(high - low + 1)
            if field == ("device_fault", "kind"):
                return stream.choice(value)
            return list(value)
        return value

    return visit(plan["cases"][family])


def load_generator(path):
    spec = importlib.util.spec_from_file_location("x5_workload_generator", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module
