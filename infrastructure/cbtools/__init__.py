"""Runtime facilities and protocol codecs for InfraCraftBench."""

import sys

from cbtools.protocols import kvp

# The suites of the F1 task packages use `from cbtools import kvp`; `import cbtools.kvp` works as well.
# Alias the actual module so its exception classes and __file__ remain identical.
sys.modules[__name__ + ".kvp"] = kvp

__all__ = ["kvp"]
