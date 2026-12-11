"""Build configured transition-waterfall requests."""

import io
import json

import polars as pl

from .assets.metric import Metric
from .assets.scoped_tables import ScopedRunTable
from .rendered_request import RenderedRequest


class _WaterfallMetric(Metric):
    """Invalidate a cached waterfall when its captured event files disappear."""

    def is_update_needed(self):
        if super().is_update_needed():
            return True
        return any(
            event is not None and event.is_update_needed()
            for context in self.results.run_contexts
            for state in getattr(context.run, "iteration_state_assets", ())
            for event in (getattr(state, "transition_events_asset", None),)
        )

    def validate_resume_history(self):
        """Reject missing events for completed checkpoints before a resume can replace them."""
        missing = set()
        for context in self.results.run_contexts:
            run = context.run
            coordinator = getattr(run, "pooled_run", None)
            checkpoint_path = getattr(coordinator, "_checkpoint_manifest_path", None)
            if not callable(checkpoint_path) or not run.parameters.outputs.checkpoint_each_step:
                continue
            for step, state in enumerate(run.iteration_state_assets, 1):
                try:
                    manifest = json.loads(checkpoint_path(step).read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    continue
                if (isinstance(manifest, dict) and manifest.get("version") == 6
                        and manifest.get("pooled_run_hash") == coordinator._checkpoint_hash(step)):
                    with coordinator._using_checkpoint_locations(manifest, step):
                        if state.transition_events_asset.is_update_needed():
                            missing.add(step)
        if missing:
            raise ValueError(
                "Transition waterfall is missing captured transition events for steps "
                f"{sorted(missing)}. Clear the saved checkpoints and rerun to regenerate the history."
            )


def transition_waterfall(
    results, *, quantity="distance", steps="all", top_n=5,
    demand_group_ids=None, view="summary",
):
    """Plan one shared calculation and render the requested view."""
    from mobility.trips.group_day_trips.transitions import transition_metrics

    if quantity not in transition_metrics._METRIC_SPECS:
        raise ValueError(f"Unknown waterfall quantity {quantity!r}.")
    if view not in {"summary", "detail", "plot"}:
        raise ValueError("Waterfall view must be 'summary', 'detail', or 'plot'.")
    if type(top_n) is not int or top_n < 1:
        raise ValueError("Waterfall top_n must be a positive integer.")
    if demand_group_ids is not None:
        if not isinstance(demand_group_ids, (list, tuple)) or not demand_group_ids:
            raise ValueError("demand_group_ids must be a non-empty list or tuple.")
        demand_group_ids = tuple(demand_group_ids)
    selected_steps = results.selected_iterations(steps)
    transitions = ScopedRunTable(results=results, table_name="transitions", iterations="last")
    demand_groups = ScopedRunTable(results=results, table_name="demand_groups", iterations="last")
    planned_outputs = transitions.planned_outputs + demand_groups.planned_outputs

    def calculate():
        transition_rows = transitions._get().collect(engine="streaming")
        demand_rows = demand_groups._get().collect(engine="streaming")
        rows = []
        for context in results.run_contexts:
            condition = (
                (pl.col("scenario") == context.scenario)
                & (pl.col("sensitivity_case") == context.sensitivity_case_id)
                & (pl.col("day_type") == context.day_type)
                & (pl.col("replication") == context.replication)
            )
            run_transitions = transition_rows.filter(condition).with_columns(
                pl.col("step").cast(pl.UInt32)
            )
            recorded_steps = set(run_transitions["step"].to_list())
            required_steps = set(range(1, int(context.run.parameters.run.n_steps) + 1))
            missing_steps = sorted(required_steps - recorded_steps)
            if missing_steps:
                raise ValueError(
                    "Transition waterfall is missing captured transition events for steps "
                    f"{missing_steps}. Run the model again to regenerate the missing history."
                )
            totals, pairs, labels = transition_metrics._calculate_state_waterfall(
                run_transitions.lazy(), demand_rows.filter(condition).lazy(),
                context.run.population.transport_zones, quantity, top_n, demand_group_ids,
            )
            rows.append({
                "scenario": context.scenario,
                "sensitivity_case": context.sensitivity_case_id,
                "day_type": context.day_type,
                "replication": context.replication,
                "totals": totals.serialize(),
                "pairs": pairs.serialize(),
                "zone_labels": json.dumps(labels),
            })
        return pl.DataFrame(rows)

    metric = _WaterfallMetric(
        name="transition_waterfall", results=results,
        dependencies=[transitions, demand_groups], planned_outputs=planned_outputs,
        query={"quantity": quantity, "top_n": top_n, "demand_group_ids": demand_group_ids,
               "history_semantics_version": 2},
        compute=calculate, selected_iterations=transitions.selected_iterations,
    )

    def render(values):
        rendered = []
        for row in values.iter_rows(named=True):
            totals = pl.DataFrame.deserialize(io.BytesIO(row["totals"]))
            pairs = pl.DataFrame.deserialize(io.BytesIO(row["pairs"]))
            scope = {name: row[name] for name in ("scenario", "sensitivity_case", "day_type", "replication")}
            if view == "plot":
                figure = transition_metrics._build_state_waterfall_plot(
                    totals, pairs, quantity, str(transition_metrics._METRIC_SPECS[quantity]["label"]),
                    top_n, json.loads(row["zone_labels"]), selected_steps=selected_steps,
                )
                rendered.append((tuple(scope.values()), figure))
                continue
            summary, detail = transition_metrics._format_outputs(totals, pairs, transition_metrics._METRIC_SPECS[quantity])
            if view == "summary":
                table = summary
            else:
                spec = transition_metrics._METRIC_SPECS[quantity]
                baseline_value = summary.filter(pl.col("step") == 0)[str(spec["per_person_col"])].item()
                baseline = pl.DataFrame({
                    "step": [0], "state_pair": ["baseline"],
                    str(spec["delta_col"]): [baseline_value],
                }).cast({name: detail.schema[name] for name in ("step", "state_pair", str(spec["delta_col"]))})
                table = pl.concat([baseline, detail], how="diagonal_relaxed")
            allowed_steps = [0, *selected_steps]
            rendered.append(table.filter(pl.col("step").is_in(allowed_steps)).with_columns(
                *(pl.lit(value).alias(name) for name, value in scope.items())
            ))
        if view == "plot":
            return rendered[0][1] if len(rendered) == 1 else dict(rendered)
        return pl.concat(rendered, how="diagonal_relaxed")

    return RenderedRequest(metric, render, result_type="plot" if view == "plot" else "table")
