"""Executed by importlib under the registered alias name."""

import sys
from importlib import import_module

from boxer.core.module_aliases import _TARGETS

target = _TARGETS.get(__spec__.name)
if target:
    if __name__ == "__main__":
        # A legacy python -m command must run the new module's main block.
        from runpy import run_module

        run_module(target, run_name="__main__", alter_sys=True)
    else:
        # Both paths expose one module object, including its caches, locks and overrides.
        sys.modules[__name__] = import_module(target)
