"""Deterministic validator for atomic kubelet Pod in-place resource resizing.

The package is a local, stdlib-only reference model. It does not connect to
Kubernetes, kubelet, cgroups, or a node. It models the generation fence,
transactional convergence, capacity ledger, checkpoint recovery, and SLO
contracts used by a production implementation.
"""

from .acceptance import run_acceptance, write_report
from .config import ValidatorConfig
from .coordinator import ResizeCoordinator
from .models import (
    ContainerResources,
    ResizeRequest,
    ResourceSpec,
)
from .scenario import run_incident_scenario, run_rollback_restart_drill

__version__ = "1.0.0"

__all__ = [
    "ContainerResources",
    "ResizeCoordinator",
    "ResizeRequest",
    "ResourceSpec",
    "ValidatorConfig",
    "run_acceptance",
    "run_incident_scenario",
    "run_rollback_restart_drill",
    "write_report",
]
