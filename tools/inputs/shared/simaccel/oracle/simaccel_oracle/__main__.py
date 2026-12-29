"""python3 -m simaccel_oracle ... (bin/simaccel-oracle is the wrapper that also isolates the interpreter)."""
import sys

from .cli import main

sys.exit(main())
