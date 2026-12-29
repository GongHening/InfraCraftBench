"""simaccel_oracle: the oracle of simaccel.md section 15 (the expected output of a request, without a daemon).

    from simaccel_oracle import Oracle
    with Oracle("sim-7b-v1") as o:                       # the public dev salt; Oracle(model, salt=16_bytes) for a run salt
        out = o.run(prompt_tokens=[1, 5, 40, 7, 6], max_tokens=16)
    with Oracle("sim-7b-v1", lora="lora-alpha", lora_version="v1") as o:       # the model with an adapter release (interface 0.2)
        out = o.run(prompt_tokens=[1, 5, 40, 7, 6], max_tokens=16)

The command line is `bin/simaccel-oracle` or `python3 -m simaccel_oracle` (cli.py).
"""
from .errors import (BadInputError, BadNumberError, ContextError, CoreError, InstallationError, InternalError, OracleError,
                     SaltError, UnknownModelError, UsageError)
from .oracle import Oracle

__version__ = "0.2"
__all__ = ["Oracle", "OracleError", "UsageError", "BadNumberError", "BadInputError", "UnknownModelError", "ContextError",
           "SaltError", "InstallationError", "InternalError", "CoreError", "__version__"]
