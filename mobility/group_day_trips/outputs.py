"""Describe the results requested from a group day-trip calculation."""

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Output:
    """An output declaration, bound to a calculation when it is planned."""

    name: str
    options: dict[str, Any]


def trip_count(
    *, by_variable=None, by_zone=None, output="table", show_sensitivity=False,
    per_replication=False, **options,
):
    """Count represented trips, optionally grouped or shown as a plot."""
    return Output("trip_count", {"by_variable": by_variable, "by_zone": by_zone,
                                 "output": output, "show_sensitivity": show_sensitivity,
                                 "per_replication": per_replication, **options})


def travel_distance(
    *, by_variable=None, by_zone=None, output="table", show_sensitivity=False,
    per_replication=False, **options,
):
    """Calculate represented travel distance."""
    return Output("travel_distance", {"by_variable": by_variable, "by_zone": by_zone,
                                      "output": output, "show_sensitivity": show_sensitivity,
                                      "per_replication": per_replication, **options})


def travel_time(
    *, by_variable=None, by_zone=None, output="table", show_sensitivity=False,
    per_replication=False, **options,
):
    """Calculate represented travel time."""
    return Output("travel_time", {"by_variable": by_variable, "by_zone": by_zone,
                                  "output": output, "show_sensitivity": show_sensitivity,
                                  "per_replication": per_replication, **options})


def cost(
    *, by_variable=None, by_zone=None, output="table", show_sensitivity=False,
    per_replication=False, **options,
):
    """Calculate represented generalized travel cost."""
    return Output("cost", {"by_variable": by_variable, "by_zone": by_zone,
                           "output": output, "show_sensitivity": show_sensitivity,
                           "per_replication": per_replication, **options})


def ghg_emissions(
    *, by_variable=None, by_zone=None, output="table", show_sensitivity=False,
    per_replication=False, **options,
):
    """Calculate represented greenhouse gas emissions."""
    return Output("ghg_emissions", {"by_variable": by_variable, "by_zone": by_zone,
                                    "output": output, "show_sensitivity": show_sensitivity,
                                    "per_replication": per_replication, **options})


def plan_steps(*, steps="last", columns=None):
    """Return the transient plan steps table."""
    return Output("plan_steps", {"steps": steps, "columns": columns})


def parameters(*, recursive=True):
    """Describe the model parameters for each scenario and replication."""
    return Output("parameters", {"recursive": recursive})


def demand_groups(*, steps="last", columns=None):
    """Return the transient demand groups table."""
    return Output("demand_groups", {"steps": steps, "columns": columns})


def costs(*, steps="last", columns=None):
    """Return the transient travel costs table."""
    return Output("costs", {"steps": steps, "columns": columns})


def transitions(*, steps="last", columns=None):
    """Return the transient plan transitions table."""
    return Output("transitions", {"steps": steps, "columns": columns})


def step_metrics(*, steps="last", columns=None):
    """Return simulation step diagnostics."""
    return Output("step_metrics", {"steps": steps, "columns": columns})


def adaptive_search_diagnostics(*, columns=None):
    """Return adaptive search diagnostics."""
    return Output("adaptive_search_diagnostics", {"columns": columns})


def mnl_od_mode_flows():
    """Return the final inner mode-choice flow estimate."""
    return Output("mnl_od_mode_flows", {})


def immobility(**options):
    """Calculate the share of people who do not travel."""
    return Output("immobility", options)


def trip_count_by_demand_group(**options):
    """Count represented trips by demand group."""
    return Output("trip_count_by_demand_group", options)


def activity_duration_distribution(*, output="table", show_sensitivity=False, **options):
    """Calculate or plot the distribution of activity durations."""
    return Output("activity_duration_distribution", {"output": output, "show_sensitivity": show_sensitivity, **options})


def activity_time_series(*, output="table", show_sensitivity=False, **options):
    """Calculate or plot activity occupancy over the day."""
    return Output("activity_time_series", {"output": output, "show_sensitivity": show_sensitivity, **options})


def opportunity_occupation(*, output="table", show_sensitivity=False, **options):
    """Calculate or plot occupation of activity opportunities."""
    return Output("opportunity_occupation", {"output": output, "show_sensitivity": show_sensitivity, **options})
