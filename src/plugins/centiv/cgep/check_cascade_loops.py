"""Detect reservoir routes that produce more energy than they consume."""

import logging
from typing import TYPE_CHECKING, TypedDict

import networkx as nx

if TYPE_CHECKING:
    from .gen_hydrocasc import HydroDetailCascade

logger = logging.getLogger(__name__)


class CascadeLoop(TypedDict):
    reservoirs: list[str]
    edges: list[tuple[str, str, int, str, str, float]]
    net_MWh_per_m3: float


def _parameter_value(parameter, generator_id: int) -> float:
    if generator_id not in parameter:
        return 0.0
    entry = parameter[generator_id]
    return float(getattr(entry, "value", entry))


def check_cascade_loops(
    hydrocasc: "HydroDetailCascade", baseMVA: float, tol: float = 1e-12,
    verbose: bool = True, *, stop_at_first: bool = False,
) -> list[CascadeLoop]:
    """Report cycles whose best available units gain more than tol MWh/m³.

    Bellman–Ford avoids enumerating elementary cycles in a valid cascade.
    When stopping at the first violation, use its negative cycle as a witness
    if the reported gain exceeds the tolerance.
    """
    model = hydrocasc.model
    graph = nx.DiGraph()
    graph.add_nodes_from(hydrocasc.res_idx_to_name[r] for r in model.Reservoirs)
    flow_scale = hydrocasc._get_internal_flow_scale()
    skipped = 0

    for generator_id, info in hydrocasc.gen_details.items():
        upper, lower = info.get("from_res"), info.get("to_res")
        if upper is None or lower is None or upper == lower:
            continue

        name = info.get("GenName", f"ID {generator_id}")
        directions = (
            ("can_turbine", upper, lower, model.MaxPgenCas, model.QmaxTurbCas, "turb", -1),
            ("can_pump", lower, upper, model.MaxPpumpCas, model.QmaxPumpCas, "pump", 1),
        )
        for can_operate, source, target, power, flow, role, sign in directions:
            if not info.get(can_operate):
                continue
            power_pu = _parameter_value(power, generator_id)
            flow_m3h = _parameter_value(flow, generator_id) * flow_scale
            if power_pu <= 0 or flow_m3h <= 0:
                skipped += 1
                continue

            weight = sign * power_pu * baseMVA / flow_m3h
            current = graph.get_edge_data(source, target)
            if current is None or weight < current["weight"]:
                graph.add_edge(source, target, unit_id=generator_id, unit_name=name,
                               role=role, weight=weight)

    violations: list[CascadeLoop] = []
    if stop_at_first:
        # A virtual source makes every component reachable in one search.
        origin = object()
        reservoirs = list(graph)
        graph.add_node(origin)
        graph.add_weighted_edges_from((origin, reservoir, 0.0) for reservoir in reservoirs)
        try:
            ring = nx.find_negative_cycle(graph, origin)
        except nx.NetworkXError:
            ring = []
        finally:
            graph.remove_node(origin)
        if ring:
            witness = _describe_loop(graph, ring)
            if witness["net_MWh_per_m3"] > tol:
                violations.append(witness)
            else:
                violations = _find_violations(graph, tol, stop_at_first=True)
    elif nx.negative_edge_cycle(graph):
        violations = _find_violations(graph, tol, stop_at_first=False)

    if verbose:
        logger.info("Cascade loop check: %d reservoirs, %d connections, %d violations, %d unit directions skipped",
                    graph.number_of_nodes(), graph.number_of_edges(), len(violations), skipped)
        for loop in violations:
            logger.warning("Energy-creating cascade loop %s gains %.6g MWh/m³",
                           " → ".join(loop["reservoirs"]), loop["net_MWh_per_m3"])
            for source, target, unit_id, name, role, weight in loop["edges"]:
                logger.info("  %s → %s via %s %s (%s): %+.6g MWh/m³",
                            source, target, role, unit_id, name, weight)
    return violations


def _find_violations(graph: nx.DiGraph, tol: float, *, stop_at_first: bool) -> list[CascadeLoop]:
    violations = []
    for cycle in nx.simple_cycles(graph):
        loop = _describe_loop(graph, cycle + [cycle[0]])
        if loop["net_MWh_per_m3"] > tol:
            violations.append(loop)
            if stop_at_first:
                break
    return violations


def _describe_loop(graph: nx.DiGraph, ring: list[str]) -> CascadeLoop:
    edges = []
    for source, target in zip(ring, ring[1:]):
        edge = graph[source][target]
        edges.append((source, target, edge["unit_id"], edge["unit_name"], edge["role"], edge["weight"]))
    return {"reservoirs": ring, "edges": edges, "net_MWh_per_m3": -sum(edge[-1] for edge in edges)}
