"""Executable crash/restart persistence demonstration."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .contracts import CandidatePacket
from .enums import TriggerClass
from .sidecar_store import SidecarStore


def run(db_path: Path) -> dict:
    first_process = SidecarStore(db_path)
    first_process.initialize()
    first_process.nominate(
        CandidatePacket(
            candidate_id="demo-candidate",
            semantic_identity="demo-semantic-event",
            source_ref="demo:invocation",
            source_hash="sha256:demo-source",
            trigger_class=TriggerClass.INVOCATION_BOUND,
            evidence_summary="runtime-supplied demo evidence",
        )
    )
    issued = first_process.admit(
        "demo-candidate",
        {"decision": "ADMIT", "schema": "handoff-v0.1"},
        destination_hint="ORCHESTRATOR_V0_1",
    )
    del first_process

    fresh_process = SidecarStore(db_path)
    fresh_process.initialize()
    candidate = fresh_process.get_candidate("demo-candidate")
    transition = fresh_process.get_transition(issued.transition_id)
    retry = fresh_process.admit(
        "demo-candidate",
        {"schema": "handoff-v0.1", "decision": "ADMIT"},
        destination_hint="ORCHESTRATOR_V0_1",
    )
    result = {
        "candidate_status": candidate["status"],
        "delivery_state": transition["delivery_state"],
        "transition_id_before_restart": issued.transition_id,
        "transition_id_after_restart": retry.transition_id,
        "transition_reused": retry.reused,
        "outbox_count": fresh_process.count("orchestration_outbox"),
    }
    result["pass"] = (
        result["candidate_status"] == "ADMIT_PENDING"
        and result["delivery_state"] == "READY"
        and result["transition_id_before_restart"] == result["transition_id_after_restart"]
        and result["outbox_count"] == 1
    )
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("db_path", type=Path)
    args = parser.parse_args()
    print(json.dumps(run(args.db_path), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
