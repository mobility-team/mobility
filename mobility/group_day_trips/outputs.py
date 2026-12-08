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


def demand_group_metric(metric="travel_distance", **options):
    """Calculate a weighted travel metric for each residential demand group."""
    return Output("demand_group_metric", {"metric": metric, **options})


def zone_map(metric="trip_count", **options):
    """Map a selected metric, optionally against a scenario or model."""
    return Output("zone_map", {"metric": metric, **options})


def od_flows(**options):
    """Count or map represented origin–destination flows."""
    return Output("od_flows", options)


def travel_indicators(*, by_variable=None, normalize=True, steps="last", output="table", **options):
    """Compare trip counts, travel time and distance with survey values."""
    return Output("travel_indicators", {"by_variable": by_variable, "normalize": normalize,
                                        "steps": steps, "output": output, **options})


def activity_duration_distribution(*, output="table", show_sensitivity=False, **options):
    """Calculate or plot the distribution of activity durations."""
    return Output("activity_duration_distribution", {"output": output, "show_sensitivity": show_sensitivity, **options})


def activity_time_series(*, output="table", show_sensitivity=False, **options):
    """Calculate or plot activity occupancy over the day."""
    return Output("activity_time_series", {"output": output, "show_sensitivity": show_sensitivity, **options})


def opportunity_occupation(*, output="table", show_sensitivity=False, **options):
    """Calculate or plot occupation of activity opportunities."""
    return Output("opportunity_occupation", {"output": output, "show_sensitivity": show_sensitivity, **options})


def transition_waterfall(
    *, quantity="distance", steps="all", top_n=5, demand_group_ids=None, view="summary"
):
    """Describe a transition waterfall table or plot for each run."""
    return Output("transition_waterfall", {
        "quantity": quantity, "steps": steps, "top_n": top_n,
        "demand_group_ids": demand_group_ids, "view": view,
    })


def calibration_loss(*, view="summary", steps="last", group_columns=None, epsilon=None, observed_plan_steps=None):
    """Describe a calibration loss diagnostic."""
    return Output("calibration_loss", {
        "view": view, "steps": steps, "group_columns": group_columns, "epsilon": epsilon,
        "observed_plan_steps": observed_plan_steps,
    })


def trip_pattern_entropy(*, view="summary", steps="last", epsilon=None, observed_plan_steps=None):
    """Describe a trip-pattern entropy diagnostic."""
    return Output("trip_pattern_entropy", {"view": view, "steps": steps, "epsilon": epsilon,
                                           "observed_plan_steps": observed_plan_steps})


def trip_count_distribution(*, view="comparison", steps="last", epsilon=None, observed_plan_steps=None):
    """Describe a trip-count distribution diagnostic."""
    return Output("trip_count_distribution", {"view": view, "steps": steps, "epsilon": epsilon,
                                              "observed_plan_steps": observed_plan_steps})


def routing(routes, *, destination=None, overwrite=False):
    """Describe route geometries and an optional GeoPackage export."""
    return Output("routing", {"routes": routes, "destination": destination, "overwrite": overwrite})


def public_transport_network(*, destination=None, overwrite=False):
    """Describe public-transport network geometry and an optional export."""
    return Output("public_transport_network", {"destination": destination, "overwrite": overwrite})


def car_traffic(*, steps="last", destination=None, overwrite=False):
    """Describe congestion geometry for selected steps and optional exports."""
    return Output("car_traffic", {"steps": steps, "destination": destination, "overwrite": overwrite})


def travel_costs(ref_costs, *, variable="time", steps="last", output="table", destination=None,
                 overwrite=False, width=760, height=560):
    """Compare modeled travel costs with reference observations."""
    return Output("travel_costs", {
        "ref_costs": ref_costs, "variable": variable, "steps": steps, "output": output,
        "destination": destination, "overwrite": overwrite, "width": width, "height": height,
    })


def modal_share_delta_animation(
    *, reference, modes, steps="all", by_zone="home_zone", duration_ms=500,
    value_type="modal_share_delta", inner_zones_only=False, color_range=None,
    labels=True, width=1200, height=850, max_labels=30, simplify_tolerance=50.0,
    destination=None, overwrite=False, scenarios=None, show_sensitivity=False,
    replication_pairs=None,
):
    """Describe animated maps of per-step mode-share or trip-count changes."""
    return Output("modal_share_delta_animation", {
        "reference": reference, "modes": modes, "steps": steps, "by_zone": by_zone,
        "duration_ms": duration_ms, "value_type": value_type, "inner_zones_only": inner_zones_only,
        "color_range": color_range, "labels": labels, "width": width, "height": height,
        "max_labels": max_labels, "simplify_tolerance": simplify_tolerance,
        "destination": destination, "overwrite": overwrite, "scenarios": scenarios,
        "show_sensitivity": show_sensitivity, "replication_pairs": replication_pairs,
    })


def mean_utility(*, by_zone="home_zone", output="table", **options):
    """Calculate the population-weighted mean plan utility."""
    return Output("mean_utility", {"by_zone": by_zone, "output": output, **options})


def modal_share_evolution(
    *, reference=None, steps="all", modes=None, aggregate_public_transport=True,
    inner_zones_only=False, chart_type=None, output="table", destination=None,
    overwrite=False, width=980, height=560, scenarios=None, show_sensitivity=False,
    replication_pairs=None,
):
    """Describe mode shares or paired changes over simulation steps."""
    return Output("modal_share_evolution", {
        "reference": reference, "steps": steps, "modes": modes,
        "aggregate_public_transport": aggregate_public_transport, "inner_zones_only": inner_zones_only,
        "chart_type": chart_type, "output": output, "destination": destination, "overwrite": overwrite,
        "width": width, "height": height, "scenarios": scenarios,
        "show_sensitivity": show_sensitivity, "replication_pairs": replication_pairs,
    })
