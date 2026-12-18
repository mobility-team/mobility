"""Select one representative work stop for each weighted daily allocation."""

from mobility.activities.work.usual_workplaces import ARRONDISSEMENTS


SCOPE = ["scenario", "sensitivity_case", "day_type", "replication"]


def longest_activity_stops(plan_steps, activity):
    """Select the longest stop per allocation; break ties by step order."""
    stops = plan_steps[plan_steps["activity"].astype(str) == activity].copy()
    keys = SCOPE + ["demand_group_id", "demand_subgroup_id", "activity_seq_id", "time_seq_id", "dest_seq_id", "mode_seq_id"]
    stops["duration_per_pers"] = stops["duration"] / stops["n_persons"]
    return stops.sort_values(keys + ["duration_per_pers", "seq_step_index"], ascending=[True] * len(keys) + [False, True], kind="stable").drop_duplicates(keys)


def commune(code):
    """Map French arrondissements to their complete commune."""
    if not isinstance(code, str):
        return None
    return "fr-" + ARRONDISSEMENTS.get(code[3:], code[3:]) if code.startswith("fr-") else code


def prepare_activity_stops(plan_steps, zones, activity):
    """Select one activity stop and map both ends to complete communes."""
    zone_codes = zones.set_index("transport_zone_id")["local_admin_unit_id"].map(commune)
    zone_codes.index = zone_codes.index.astype(str)
    stops = longest_activity_stops(plan_steps, activity)
    stops["home"] = stops["home_zone_id"].astype(str).map(zone_codes)
    stops["destination"] = stops["to"].astype(str).map(zone_codes)
    return stops, zone_codes


def average_complete_replications(rows, groups, values):
    """Average only when every replication has an available value."""
    grouped = rows.groupby(groups, dropna=False)
    result = grouped.size().rename("total_replications").reset_index()
    for value in values:
        summary = grouped[value].agg(["mean", "count"]).reset_index()
        summary = summary.rename(columns={"mean": value, "count": f"{value}_replications"})
        result = result.merge(summary, on=groups)
        result.loc[result[f"{value}_replications"] != result["total_replications"], value] = float("nan")
    return result
