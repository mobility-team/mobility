"""Select one representative work stop for each weighted daily allocation."""

SCOPE = ["scenario", "sensitivity_case", "day_type", "replication"]


def longest_work_stops(plan_steps):
    work = plan_steps[plan_steps["activity"].astype(str) == "work"].copy()
    keys = SCOPE + ["demand_group_id", "demand_subgroup_id", "activity_seq_id", "time_seq_id", "dest_seq_id", "mode_seq_id"]
    work["duration_per_pers"] = work["duration"] / work["n_persons"]
    return work.sort_values(keys + ["duration_per_pers", "seq_step_index"], ascending=[True] * len(keys) + [False, True], kind="stable").drop_duplicates(keys)
