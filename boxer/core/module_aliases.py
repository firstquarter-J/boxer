"""Resolve package exports and former import paths on demand."""

import sys
from collections.abc import Mapping
from importlib import import_module
from importlib.machinery import PathFinder
from importlib.util import spec_from_file_location
from pathlib import Path
from typing import Any

_TARGETS: dict[str, str] = {}
_REDIRECT = Path(__file__).with_name("_module_redirect.py")


class _ModuleAliasFinder:
    @staticmethod
    def find_spec(fullname, path=None, target=None):
        if fullname in _TARGETS:
            return spec_from_file_location(fullname, _REDIRECT)
        return None


def install_module_aliases(package: str, aliases: Mapping[str, str]) -> None:
    """Register old and new names relative to the same package without importing either."""
    _TARGETS.update({f"{package}.{old}": f"{package}.{new}" for old, new in aliases.items()})
    if _ModuleAliasFinder not in sys.meta_path:
        # Resolve registered moves before filesystem lookup, even in an overlaid installation.
        index = next((i for i, finder in enumerate(sys.meta_path) if finder is PathFinder), len(sys.meta_path))
        sys.meta_path.insert(index, _ModuleAliasFinder)


def resolve_lazy_export(name: str, modules: Mapping[str, str], namespace: dict[str, Any]) -> Any:
    """Load an exported symbol on first use and cache it in the requesting package."""
    module_name = modules.get(name)
    if module_name is None:
        raise AttributeError(f"module {namespace['__name__']!r} has no attribute {name!r}")
    value = getattr(import_module(module_name), name)
    namespace[name] = value
    return value
