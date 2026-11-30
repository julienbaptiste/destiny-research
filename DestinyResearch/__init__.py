"""Public package entry point for DestinyResearch."""
from DestinyResearch import dr
from DestinyResearch.dr import *  # noqa: F401,F403
from DestinyResearch.dr import __all__ as _public

__all__ = [*_public, "dr"]
