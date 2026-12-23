import polars as pl

from benchmarks.alternatives import alternative_outputs, summarize_alternatives


def test_counts_search_and_distinct_positive_plan_allocations():
    scope = {"scenario": "base", "sensitivity_case": "base", "day_type": "weekday",
             "replication": 0, "step": 2}
    common = {**scope, "demand_group_id": 1, "demand_subgroup_id": 0,
              "activity_seq_id": 1, "time_seq_id": 1, "dest_seq_id": 1,
              "mode_seq_id": 1, "n_persons": 5.0}
    plans = pl.DataFrame([
        {**common, "mode": "walk"},
        {**common, "mode": "car"},
        {**common, "mode_seq_id": 2, "mode": "walk"},
        {**common, "mode_seq_id": 3, "mode": "bicycle", "n_persons": 0.0},
    ]).lazy()
    diagnostics = pl.DataFrame([
        {"phase": "inner", "generated_mode_sequences": 7, "unique_pool_size": 10},
        {"phase": "inner", "generated_mode_sequences": 3, "unique_pool_size": 12},
        {"phase": "outer", "generated_mode_sequences": None, "unique_pool_size": 12},
    ])
    tables, summary = summarize_alternatives({
        "alternative_diagnostics": diagnostics,
        "alternative_plan_steps": plans,
    })
    assert summary["generated_mode_sequences_across_search_batches"] == 10
    assert summary["maximum_shared_candidate_pool_size"] == 12
    assert summary["selected_plan_allocations_final_step"] == 2
    assert summary["generated_complete_plans"] is None
    assert tables["alternative_selected"]["selected_mode_count"].to_list() == [2]
    assert tables["alternative_search"].height == 3


def test_declarations_request_only_required_columns(monkeypatch):
    calls = []
    monkeypatch.setattr("mobility.outputs.adaptive_search_diagnostics", lambda model: "diagnostics")
    monkeypatch.setattr("mobility.outputs.plan_steps", lambda model, **kwargs: calls.append(kwargs) or "plans")
    assert alternative_outputs(object()) == {
        "alternative_diagnostics": "diagnostics", "alternative_plan_steps": "plans",
    }
    assert "mode" in calls[0]["columns"]
    assert "n_persons" in calls[0]["columns"]


def test_owned_result_tables_are_summarized_without_collecting_plan_rows():
    from mobility.trips.group_day_trips.results.result_table import ResultTable

    scope = {"scenario": "base", "sensitivity_case": "base", "day_type": "weekday",
             "replication": 0, "step": 1}
    common = {**scope, "demand_group_id": 1, "demand_subgroup_id": 0,
              "activity_seq_id": 0, "time_seq_id": 0, "dest_seq_id": 0,
              "mode_seq_id": 0, "n_persons": 5.0, "mode": "stay-home"}
    plans = ResultTable()
    diagnostics = ResultTable()
    try:
        plans._append(pl.DataFrame([common]))
        diagnostics._append(pl.DataFrame([
            {"phase": "inner", "generated_mode_sequences": 1, "unique_pool_size": 2},
        ]))
        tables, summary = summarize_alternatives({
            "alternative_diagnostics": diagnostics,
            "alternative_plan_steps": plans,
        })
        assert summary["selected_plan_allocations_final_step"] == 1
        assert tables["alternative_selected"]["selected_mode_count"].to_list() == [0]
    finally:
        plans.close()
        diagnostics.close()
