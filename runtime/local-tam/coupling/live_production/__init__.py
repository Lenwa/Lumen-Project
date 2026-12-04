# Fail closed before any production-live module imports bare tam.* symbols.
from .tam_binding import ensure_v0412_binding
ensure_v0412_binding()

from .authority import AuthorityBundleRejected, AuthorityInputRequired, ProductionAuthorityCoordinator
from .destination import ExternalWriteRequired, SupervisedLibraryHistoryDestination
from .orchestrator import ProductionSupervisedLiveCouplingOrchestrator
from .policy import SupervisedLiveHistoryPolicy
from .routing import SealedLiveHistoryRoute, SupervisedLiveRouteClassifier
from .runtime import (
    ProductionSupervisedInvocationDispatcher,
    ProductionSupervisedLiveRuntime,
    build_production_supervised_live_runtime,
)

# Audit again after all production-live modules have imported their tam.* dependencies.
ensure_v0412_binding()

__all__ = [
    "AuthorityBundleRejected",
    "AuthorityInputRequired",
    "ProductionAuthorityCoordinator",
    "ExternalWriteRequired",
    "SupervisedLibraryHistoryDestination",
    "ProductionSupervisedLiveCouplingOrchestrator",
    "SupervisedLiveHistoryPolicy",
    "SealedLiveHistoryRoute",
    "SupervisedLiveRouteClassifier",
    "ProductionSupervisedInvocationDispatcher",
    "ProductionSupervisedLiveRuntime",
    "build_production_supervised_live_runtime",
]
