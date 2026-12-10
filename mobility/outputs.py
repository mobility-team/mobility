"""Output declarations for a shared Mobility execution batch."""

from dataclasses import dataclass
from typing import Any, Callable


@dataclass(frozen=True, eq=False)
class Output:
    """A result requested from a configured model or another output."""

    kind: str
    model: Any = None
    options: dict | None = None
    source: "Output | None" = None
    transform: Callable | None = None


def trip_count(model, *, scenario=None, steps="last", **options):
    """Count trips for a selected scenario and simulation step."""
    return Output("trip_count", model, {"scenario": scenario, "steps": steps, **options})


def travel_time(model, *, scenario=None, steps="last", **options):
    """Calculate travel time for a selected scenario and simulation step."""
    return Output("travel_time", model, {"scenario": scenario, "steps": steps, **options})


def plan_steps(model, *, scenario=None, steps="last", columns=None):
    """Return a disk-backed table of plan steps."""
    return Output("plan_steps", model, {"scenario": scenario, "steps": steps, "columns": columns})


def transport_costs(model, *, scenario=None, steps=1):
    """Calculate free-flow transport costs without advancing the simulation."""
    return Output("transport_costs", model, {"scenario": scenario, "steps": steps})


def derived(source, transform):
    """Apply a calculation to another declared output."""
    if not isinstance(source, Output) or not callable(transform):
        raise TypeError("derived needs an output and a callable transform.")
    return Output("derived", source=source, transform=transform)
