from __future__ import annotations

from dataclasses import dataclass

from .authoritative_state import AuthoritativeStateResolver, TamAuthenticatedAuthoritySource
from .gate import HistoryCurrentPromotionGate


@dataclass
class ProductionPromotionRuntime:
    resolver: AuthoritativeStateResolver
    gate: HistoryCurrentPromotionGate

    def close(self) -> None:
        close = getattr(self.gate.ledgers, "close", None)
        if callable(close):
            close()


def build_production_promotion_runtime(*, ledgers, authority_dir, candidate_authenticity_gate,
                                       evidence_path, history_artifact_path, current_artifact_path):
    source = TamAuthenticatedAuthoritySource(
        ledgers=ledgers,
        evidence_path=evidence_path,
        history_artifact_path=history_artifact_path,
        current_artifact_path=current_artifact_path,
    )
    resolver = AuthoritativeStateResolver(source=source)
    gate = HistoryCurrentPromotionGate(
        ledgers=ledgers,
        authority_dir=authority_dir,
        candidate_authenticity_gate=candidate_authenticity_gate,
        authoritative_state_resolver=resolver,
    )
    return ProductionPromotionRuntime(resolver=resolver, gate=gate)
