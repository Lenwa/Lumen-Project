"""Bounded graph inspection for candidate-state lifecycle safety."""

from collections import deque
from typing import Dict, FrozenSet, List, Set, Tuple


ACTIVE_GRAPH: Dict[str, FrozenSet[str]] = {
    "ACTIVE": frozenset({"DEFERRED", "ADMIT_PENDING", "REJECTED", "EXPIRED", "SUPERSEDED"}),
    "DEFERRED": frozenset({"ADMIT_PENDING", "REJECTED", "EXPIRED", "SUPERSEDED"}),
    "ADMIT_PENDING": frozenset({"ADMIT_BLOCKED", "CLOSED_ADMITTED"}),
    "ADMIT_BLOCKED": frozenset(),
    "CLOSED_ADMITTED": frozenset(),
    "REJECTED": frozenset({"RECONSIDERED_ACTIVE"}),
    "EXPIRED": frozenset({"RECONSIDERED_ACTIVE"}),
    "SUPERSEDED": frozenset({"RECONSIDERED_ACTIVE"}),
    "RECONSIDERED_ACTIVE": frozenset({"DEFERRED", "ADMIT_PENDING", "REJECTED", "EXPIRED", "SUPERSEDED"}),
}


FORBIDDEN_EDGES = {
    ("ADMIT_BLOCKED", "ACTIVE"),
    ("CLOSED_ADMITTED", "ACTIVE"),
    ("EXPIRED", "ACTIVE"),
    ("REJECTED", "ACTIVE"),
    ("DEFERRED", "DEFERRED"),
}


def inspect_state_machine(max_depth: int = 8) -> dict:
    edges = {(src, dst) for src, targets in ACTIVE_GRAPH.items() for dst in targets}
    direct_violations = sorted(edges & FORBIDDEN_EDGES)
    queue = deque([("ACTIVE", 0, ("ACTIVE",), 0)])
    explored: Set[Tuple[str, int, int]] = set()
    paths: List[Tuple[str, ...]] = []
    admit_transition_violations: List[Tuple[str, ...]] = []
    while queue:
        state, depth, path, admit_count = queue.popleft()
        marker = (state, depth, admit_count)
        if marker in explored:
            continue
        explored.add(marker)
        paths.append(path)
        if depth >= max_depth:
            continue
        for target in ACTIVE_GRAPH[state]:
            next_count = admit_count + (1 if target == "ADMIT_PENDING" else 0)
            next_path = path + (target,)
            if next_count > 1:
                admit_transition_violations.append(next_path)
            queue.append((target, depth + 1, next_path, next_count))
    return {
        "states": len(ACTIVE_GRAPH),
        "edges": len(edges),
        "bounded_paths": len(paths),
        "direct_forbidden_edges": direct_violations,
        "multiple_admit_transition_paths": admit_transition_violations,
        "safe": not direct_violations and not admit_transition_violations,
        "max_depth": max_depth,
    }
