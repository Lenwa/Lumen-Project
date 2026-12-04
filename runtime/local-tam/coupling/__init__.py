"""Lumen Coupling / Orchestration successor.

Imports are lazy so the production-live subpackage can seal its TAM v0.4.12
binding before the inherited orchestrator imports any ``tam.*`` module.
"""

__all__ = ["InvocationDispatcher", "CouplingOrchestrator"]


def __getattr__(name):
    if name == "InvocationDispatcher":
        from .dispatcher import InvocationDispatcher
        return InvocationDispatcher
    if name == "CouplingOrchestrator":
        from .orchestrator import CouplingOrchestrator
        return CouplingOrchestrator
    raise AttributeError(name)
