"""Explicit check registry: an unknown check is an error, never a passing probe."""
from importlib import import_module

MODULES = ('api', 'fairness', 'inference', 'metrics', 'operations', 'prefix', 'replicas')
CHECKS = {}


def check(*names):
    def register(function):
        for name in names:
            if name in CHECKS:
                raise ValueError(f'duplicate F2 checker: {name}')
            CHECKS[name] = function
        return function
    return register


def load():
    for name in MODULES:
        import_module(f'native_grader.f2.{name}')


def resolve(identity):
    """The checker of a check ID like F2-D4-LEAF-001."""
    load()
    if not identity.startswith('F2-D4-'):
        raise KeyError(identity)
    return CHECKS[identity.removeprefix('F2-D4-')]


def run(ctx):
    resolve(ctx.test['id'])(ctx)
