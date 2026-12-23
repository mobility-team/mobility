"""Summarize search diagnostics and final allocated plans for benchmarks."""

import mobility
import polars as pl


SCOPE = ["scenario", "sensitivity_case", "day_type", "replication", "step"]
PLAN_KEYS = [
    "demand_group_id", "demand_subgroup_id", "activity_seq_id", "time_seq_id",
    "dest_seq_id", "mode_seq_id",
]


def alternative_outputs(model):
    """Request recorded search diagnostics and only the plan columns needed."""
    return {
        "alternative_diagnostics": mobility.outputs.adaptive_search_diagnostics(model),
        "alternative_plan_steps": mobility.outputs.plan_steps(
            model, columns=SCOPE + PLAN_KEYS + ["mode", "n_persons"],
        ),
    }


def summarize_alternatives(results):
    """Return small tables and scalars without collecting the full plan steps.

    Generated mode sequences are search-batch counts, not counts of complete
    plans. Pool sizes are shared across the cohort. Final selected plans are
    distinct demand-unit and plan keys with positive represented population.
    """
    diagnostics = results["alternative_diagnostics"]
    if not isinstance(diagnostics, pl.DataFrame):
        diagnostics = diagnostics.collect()
    plan_steps = results["alternative_plan_steps"]
    if isinstance(plan_steps, pl.DataFrame):
        plan_steps = plan_steps.lazy()
    selected = (
        plan_steps.filter(pl.col("n_persons") > 0)
        .group_by(SCOPE + PLAN_KEYS)
        .agg(
            pl.col("mode").filter(pl.col("activity_seq_id") != 0)
            .drop_nulls().unique().alias("modes"),
        )
        .group_by(SCOPE)
        .agg(
            pl.len().alias("selected_plan_allocations"),
            pl.col("modes").explode().drop_nulls().n_unique().alias("selected_mode_count"),
        )
        .sort(SCOPE)
        .collect()
    )
    columns = [
        "scenario", "sensitivity_case", "day_type", "replication", "phase",
        "outer_step", "search_batch", "generated_mode_sequences", "unique_pool_size",
    ]
    available = [column for column in columns if column in diagnostics.columns]
    search = diagnostics.select(available)
    generated = None
    retained = None
    if "phase" in search.columns and "generated_mode_sequences" in search.columns:
        inner = search.filter(pl.col("phase") == "inner")
        if inner.height and inner["generated_mode_sequences"].null_count() < inner.height:
            generated = inner["generated_mode_sequences"].sum()
    if "unique_pool_size" in search.columns and search.height:
        retained = search["unique_pool_size"].max()
    selected_count = int(selected["selected_plan_allocations"].sum()) if selected.height else 0
    return {"alternative_search": search, "alternative_selected": selected}, {
        "generated_mode_sequences_across_search_batches": generated,
        "maximum_shared_candidate_pool_size": retained,
        "selected_plan_allocations_final_step": selected_count,
        "generated_complete_plans": None,
        "pruned_complete_plans": None,
    }
