from __future__ import annotations

from collections.abc import Sequence
import hashlib
import json
import logging
from typing import TYPE_CHECKING

import polars as pl

from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.runtime.assets.resolver import asset_resolution_context, get_current_asset_resolver
from mobility.trips.group_day_trips.core.pooled_run_result import SimulationDemand
from mobility.trips.group_day_trips.evaluation.iteration_metrics import IterationMetricsHistory
from mobility.trips.group_day_trips.results.selection import (
    last_iteration_for_run, selected_iterations, validate_iterations,
)

if TYPE_CHECKING:
    from mobility.trips.group_day_trips.results.results import GroupDayTripsResultPlanner

IterationSelector = str | int | list[int] | range


def release_scoped_run_tables(
    iteration: int,
    requested_tables: Sequence["ScopedRunTable"] = (),
) -> None:
    """Release large run tables once one iteration's result has been reduced."""
    resolver = get_current_asset_resolver()
    if resolver is None:
        return

    scoped_tables = {
        asset.inputs_hash: asset
        for asset in tuple(resolver.in_memory_assets.values())
        if isinstance(asset, ScopedRunTable)
    }
    scoped_tables.update({asset.inputs_hash: asset for asset in requested_tables})

    for asset in scoped_tables.values():
        if iteration not in asset.selected_iterations:
            continue

        resolver.release_in_memory_asset(asset)
        # Demand groups are invariant across iterations and are reused by every
        # metric. Keep their small table in this resolver until the runner ends.
        if asset.table_name == "demand_groups":
            continue
        for run_index, output_assets in enumerate(asset.run_output_assets):
            if asset.uses_last_iteration:
                output_index = 0
            else:
                run_iterations = asset.selected_iterations_by_run[run_index]
                if iteration not in run_iterations:
                    continue
                output_index = run_iterations.index(iteration)
            if output_index < len(output_assets):
                resolver.release_in_memory_asset(output_assets[output_index])


class ScopedRunTable(InMemoryAsset):
    """Assemble one requested table across scenarios and replications."""

    def __init__(
        self,
        *,
        table_name: str,
        results: "GroupDayTripsResultPlanner" | None = None,
        run_contexts: Sequence | None = None,
        iterations: IterationSelector = "last",
        columns: list[str] | tuple[str, ...] | None = None,
        strict_columns: bool = False,
    ) -> None:
        if results is not None and run_contexts is not None:
            raise ValueError("Provide either results or run_contexts, not both.")
        if results is not None:
            run_contexts = results.run_contexts
        if not run_contexts:
            raise ValueError("ScopedRunTable needs at least one run context.")

        self.results = results
        self.run_contexts = list(run_contexts)
        self.owner = getattr(results, "owner", results)
        self.replications = tuple(sorted({context.replication for context in self.run_contexts}))
        self.table_name = table_name
        self.columns = None if columns is None else tuple(dict.fromkeys(columns))
        self.strict_columns = strict_columns
        last_iteration = max(int(context.run.parameters.run.n_steps) for context in run_contexts)
        self.iterations = validate_iterations(iterations, last_iteration)
        self.selected_iterations = selected_iterations(iterations, last_iteration)
        self.uses_last_iteration = self.iterations == "last"
        self.simulation_demand = (
            SimulationDemand(
                steps=tuple(self.selected_iterations), artifacts=(table_name,),
                final_outputs=table_name in {"plan_steps", "costs"} and self.uses_last_iteration,
                mnl_flows=table_name == "mnl_od_mode_flows",
            )
            if table_name in {
                "plans", "plan_steps", "costs", "demand_groups", "opportunities",
                "iteration_metrics", "transitions", "adaptive_search_diagnostics", "mnl_od_mode_flows",
            } else None
        )
        self.last_iterations_by_run = [
            int(run_context.run.parameters.run.n_steps)
            for run_context in self.run_contexts
        ]
        self.selected_iterations_by_run = []
        for last_iteration in self.last_iterations_by_run:
            if self.iterations == "last":
                run_iterations = [last_iteration]
            elif self.iterations == "all":
                run_iterations = list(range(1, last_iteration + 1))
            else:
                run_iterations = [
                    iteration
                    for iteration in self.iterations
                    if iteration <= last_iteration
                ]
            self.selected_iterations_by_run.append(run_iterations)

        if not any(self.selected_iterations_by_run):
            raise ValueError(
                "None of the selected runs completed the requested outer iteration(s): "
                f"{self.selected_iterations}."
            )
        self.recorded_diagnostics = None
        if self.table_name == "iteration_metrics":
            recorded = []
            for run_context, iterations in zip(self.run_contexts, self.selected_iterations_by_run):
                reader = getattr(getattr(run_context.run, "iterations", None), "read_diagnostic", None)
                if not callable(reader):
                    break
                for iteration in iterations:
                    row = reader(iteration)
                    if row is None:
                        break
                    recorded.append({**row, "scenario": run_context.scenario,
                                     "sensitivity_case": run_context.sensitivity_case_id,
                                     "day_type": run_context.day_type, "replication": run_context.replication})
                else:
                    continue
                break
            else:
                self.recorded_diagnostics = recorded
        self.run_output_assets = []
        for run_index, run_context in enumerate(self.run_contexts):
            run_iterations = self.selected_iterations_by_run[run_index]
            if self.recorded_diagnostics is not None:
                output_assets = []
            elif self.table_name in {"plans", "iteration_metrics"}:
                output_assets = [
                    run_context.run._table_asset(
                        self.table_name,
                        iteration=iteration,
                    )
                    for iteration in run_iterations
                ]
            elif self.table_name == "demand_groups":
                output_assets = [run_context.run._table_asset("demand_groups")]
            elif self.uses_last_iteration:
                output_assets = [run_context.run._table_asset(self.table_name)]
            elif self.table_name in {"plan_steps", "costs", "transitions"}:
                output_assets = [
                    run_context.run._table_asset(
                        self.table_name,
                        iteration=iteration,
                    )
                    for iteration in run_iterations
                ]
            else:
                raise ValueError(
                    f'iterations={self.iterations!r} is not available for '
                    f"`{self.table_name}`."
                )
            self.run_output_assets.append(output_assets)

        inputs = {
            "version": 9,
            "table_name": table_name,
            "iterations": tuple(self.selected_iterations),
            "iterations_by_run": tuple(
                tuple(iterations)
                for iterations in self.selected_iterations_by_run
            ),
            "uses_last_iteration": self.uses_last_iteration,
            "columns": self.columns,
            "run_outputs": tuple(
                asset
                for output_assets in self.run_output_assets
                for asset in output_assets
            ),
            "scope": tuple(
                (
                    run_context.scenario,
                    run_context.sensitivity_case_id,
                    run_context.day_type,
                    run_context.replication,
                )
                for run_context in self.run_contexts
            ),
        }
        if self.recorded_diagnostics is not None:
            inputs["recorded_digest"] = hashlib.sha256(
                json.dumps(self.recorded_diagnostics, sort_keys=True).encode()
            ).hexdigest()
        if strict_columns:
            inputs["strict_columns"] = True
        super().__init__(inputs)

    @property
    def planned_outputs(self) -> tuple:
        """Return the concrete run output assets used by this table request."""
        return tuple(
            asset
            for output_assets in self.run_output_assets
            for asset in output_assets
        )

    def _resolve(self, resolver):
        """Read a scoped table within the active execution and lane."""
        coordinator = getattr(resolver, "result_coordinator", None)
        if coordinator is not None:
            resolver.lane_scoped_tables.append(self)
            return pl.concat([
                self.compute_iteration(iteration, coordinator=coordinator)
                for iteration in self.selected_iterations
            ], how="vertical_relaxed")
        return super()._resolve(resolver)


    def compute_iteration(self, iteration: int, *, coordinator=None) -> pl.LazyFrame:
        """Build scoped rows for one step, optionally for one replication lane."""
        if iteration not in self.selected_iterations:
            raise ValueError(
                f"Iteration {iteration} is not selected for {self.table_name}."
            )

        if self.recorded_diagnostics is not None:
            selected = self.recorded_diagnostics
            if not self.uses_last_iteration:
                selected = [row for row in selected if row["step"] == iteration]
            if coordinator is not None:
                scopes = {(context.scenario, context.sensitivity_case_id, context.day_type, context.replication)
                          for context in self.run_contexts if context.run.pooled_run is coordinator}
                selected = [row for row in selected if (row["scenario"], row["sensitivity_case"],
                            row["day_type"], row["replication"]) in scopes]
            table = pl.DataFrame(selected or self.recorded_diagnostics).select(
                *[pl.col(name).cast(dtype) for name, dtype in IterationMetricsHistory.schema().items()],
                "scenario", "sensitivity_case", "day_type",
                pl.col("replication").cast(pl.Int32),
            ).with_columns(pl.col("step").cast(pl.Int32)).lazy()
            if not selected:
                table = table.limit(0)
            return self._select_columns(table)

        scoped_tables = []
        for run_index, (run_context, output_assets) in enumerate(
            zip(self.run_contexts, self.run_output_assets)
        ):
            if coordinator is not None and run_context.run.pooled_run is not coordinator:
                continue
            if not self.uses_last_iteration and iteration not in self.selected_iterations_by_run[run_index]:
                continue
            if self.table_name == "demand_groups":
                output_asset = output_assets[0]
            else:
                output_index = (
                    0
                    if self.uses_last_iteration
                    else self.selected_iterations_by_run[run_index].index(iteration)
                )
                output_asset = output_assets[output_index]

            # Resolve the actual stopping point only during execution, inside
            # the runner's shared resolver. Later requested iterations are empty.
            last_iteration = last_iteration_for_run(run_context.run)
            empty_iteration = not self.uses_last_iteration and iteration > last_iteration
            if output_asset.iteration is not None and (
                empty_iteration or self.uses_last_iteration
            ):
                output_asset = run_context.run._table_asset(
                    self.table_name, iteration=last_iteration
                )
            active_coordinator = getattr(run_context.run, "pooled_run", None)
            if (
                self.table_name == "transitions"
                and active_coordinator is not None
                and getattr(active_coordinator, "_is_running", False)
            ):
                # Transition events are already saved per step when enabled.
                # Scan them directly instead of collecting their full history.
                if self.uses_last_iteration:
                    run_context.run._execute()
                transitions = run_context.run._build_transitions()
                table = transitions.lazy() if isinstance(transitions, pl.DataFrame) else transitions
                if not self.uses_last_iteration:
                    table = table.filter(pl.col("step") == iteration)
            else:
                table = output_asset._get().lazy()
            if self.table_name == "plan_steps" and not empty_iteration:
                # Only warn when stay-home allocations account for each demand
                # group. Empty or incomplete results are not evidence of zero trips.
                schema = table.collect_schema().names()
                resolver = get_current_asset_resolver()
                scope = (run_context.scenario, run_context.sensitivity_case_id,
                         run_context.day_type, last_iteration if self.uses_last_iteration else iteration,
                         run_context.replication)
                checked = getattr(resolver, "checked_trip_scopes", set()) if resolver else set()
                check_key = (output_asset.inputs_hash, scope)
                if check_key not in checked and {"demand_group_id", "activity_seq_id", "n_persons"}.issubset(schema):
                    # Most runs contain trips. Stop reading as soon as one
                    # positive-weight trip is found; only zero candidates need
                    # a complete population coverage check.
                    has_trip = not table.filter(
                        (pl.col("activity_seq_id") != 0) & (pl.col("n_persons") > 0)
                    ).select("activity_seq_id").limit(1).collect(engine="streaming").is_empty()
                    if not has_trip:
                        summary = table.filter(pl.col("activity_seq_id") == 0).group_by("demand_group_id").agg(
                            pl.col("n_persons").sum().alias("home"),
                        ).collect(engine="streaming")
                        demand = run_context.run._table_asset("demand_groups")._get().lazy()
                        population = demand.group_by("demand_group_id").agg(
                            pl.col("n_persons").sum().alias("population")
                        ).collect(engine="streaming")
                        coverage = population.join(summary, on="demand_group_id", how="full", coalesce=True)
                        represented = population["population"].sum()
                        complete = (represented > 0 and coverage.select(
                            ((pl.col("population") - pl.col("home")).abs()
                             <= 1e-8 + 1e-9 * pl.col("population").abs())
                            .fill_null(False).all()
                        ).item())
                        if represented > 0 and not complete:
                            raise ValueError(
                                "Plan steps do not account for the represented population for "
                                f"scenario {run_context.scenario}, day {run_context.day_type}, "
                                f"step {iteration}, replication {run_context.replication}."
                            )
                        warned = getattr(resolver, "zero_trip_warnings", set()) if resolver else set()
                        if complete and scope not in warned:
                            logging.warning(
                                "No trips were represented for scenario %s, sensitivity case %s, "
                                "day %s, step %s, replication %s. Trip shares are undefined; "
                                "check the run inputs and immobility results.", *scope,
                            )
                            warned.add(scope)
                            if resolver is not None:
                                resolver.zero_trip_warnings = warned
                    if resolver is not None:
                        checked.add(check_key)
                        resolver.checked_trip_scopes = checked
            if empty_iteration:
                table = table.limit(0)
            if self.table_name in {"iteration_metrics", "transitions"}:
                iteration_expr = pl.col("step").cast(pl.Int32)
            elif self.table_name == "adaptive_search_diagnostics":
                iteration_expr = pl.col("outer_step").fill_null(
                    last_iteration
                ).cast(pl.Int32)
            else:
                output_iteration = (
                    last_iteration
                    if self.uses_last_iteration
                    else iteration
                )
                iteration_expr = pl.lit(output_iteration, dtype=pl.Int32)
            scoped_tables.append(
                self._select_columns(
                    table.with_columns(
                        scenario=pl.lit(run_context.scenario, dtype=pl.String),
                        sensitivity_case=pl.lit(run_context.sensitivity_case_id, dtype=pl.String),
                        day_type=pl.lit(run_context.day_type, dtype=pl.String),
                        step=iteration_expr,
                        replication=pl.lit(run_context.replication, dtype=pl.Int32),
                    )
                )
            )

        return pl.concat(scoped_tables, how="vertical_relaxed")

    def create_and_get_asset(self) -> pl.LazyFrame:
        """Build the requested scoped table without persisting the raw table."""
        resolver = get_current_asset_resolver()
        if resolver is not None:
            resolver.retain_assets_shared_by_roots(list(self.planned_outputs))

        scoped_tables = [
            self.compute_iteration(iteration)
            for iteration in self.selected_iterations
        ]
        return pl.concat(scoped_tables, how="vertical_relaxed")

    def _select_columns(self, table: pl.LazyFrame) -> pl.LazyFrame:
        """Return only requested columns when this scoped table is projected."""
        if self.columns is None:
            return table
        schema = table.collect_schema().names()
        if self.strict_columns:
            missing = [column for column in self.columns if column not in schema]
            if missing:
                raise ValueError(
                    f"Columns not available in {self.table_name}: {missing}. "
                    f"Available columns: {schema}."
                )
        columns = [column for column in self.columns if column in schema]
        return table.select(columns)

