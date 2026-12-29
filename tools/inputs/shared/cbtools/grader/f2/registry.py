"""Explicit check registry: an unknown check is an error, never a passing probe."""
from importlib import import_module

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
    for name in ('api', 'inference', 'operations'):
        import_module(f'cbtools.grader.f2.{name}')


def resolve(identity):
    load()
    parts=identity.split('-',2)
    if len(parts)!=3:
        raise KeyError(identity)
    return CHECKS[parts[2]]


def run(ctx):
    function = resolve(ctx.test['id'])
    function(ctx)
