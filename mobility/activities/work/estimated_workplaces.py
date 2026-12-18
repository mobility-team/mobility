"""Estimate workplace flows from daily plans and commune employment totals."""

import re

import pandas as pd
import polars as pl

from mobility.activities.work.countries.france import FrenchWorkOpportunities
from mobility.activities.work.usual_workplaces import ARRONDISSEMENTS, FrenchUsualWorkplaces
from mobility.activities.work.swiss_workplaces import SwissWorkplaceReference, estimate_swiss_workplaces
from mobility.activities.work.workplace_plans import SCOPE, average_complete_replications, commune, prepare_activity_stops
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.trips.group_day_trips.results.assets.person_metrics import add_demand_group_columns





def estimate_workplaces(prepared, demand_groups, employment, reference, homes):
    """Allocate employed residents using one longest work stop per plan."""
    work, zone_codes = prepared
    work = work.copy()
    work["workplace"] = work["destination"]
    work = work[work["home"].isin(homes)]
    work["n_persons"] = pd.to_numeric(work["n_persons"])
    scope = demand_groups[SCOPE].drop_duplicates()
    coverage = scope.merge(pd.DataFrame({"home": list(homes)}), how="cross")
    totals = work.groupby(SCOPE + ["home"], dropna=False)["n_persons"].sum().rename("work_sample_weight").reset_index()
    coverage = coverage.merge(totals, on=SCOPE + ["home"], how="left")
    coverage["work_sample_weight"] = coverage["work_sample_weight"].fillna(0.0)
    coverage["employed_residents"] = coverage["home"].map(employment["active_pop"])
    coverage["status"] = "available"
    coverage.loc[coverage["work_sample_weight"] <= 0, "status"] = "no_work_distribution"
    coverage.loc[coverage["employed_residents"].isna(), "status"] = "missing_employment_count"
    coverage.loc[~coverage["home"].isin(zone_codes.values), "status"] = "missing_home_zones"
    valid = coverage[coverage["status"] == "available"]
    work = work.merge(valid[SCOPE + ["home", "work_sample_weight", "employed_residents"]], on=SCOPE + ["home"])
    work["model_people"] = work["n_persons"] * work["employed_residents"] / work["work_sample_weight"]
    unknown = work[work["workplace"].isna()].groupby(SCOPE + ["home"], dropna=False)["model_people"].sum().rename("unresolved_people").reset_index()
    coverage = coverage.merge(unknown, on=SCOPE + ["home"], how="left")
    coverage.loc[coverage["status"] == "available", "unresolved_people"] = coverage.loc[coverage["status"] == "available", "unresolved_people"].fillna(0.0)
    pairs = work[work["workplace"].notna()].groupby(SCOPE + ["home", "workplace"], as_index=False)["model_people"].sum()
    # Include zero-valued pairs for every available replication before averaging.
    result_scope = ["scenario", "sensitivity_case", "day_type"]
    destinations = pd.concat([
        pairs[result_scope + ["home", "workplace"]],
        scope[result_scope].drop_duplicates().merge(reference["pairs"][["home", "workplace"]], how="cross"),
    ]).drop_duplicates()
    grid = coverage.merge(destinations, on=result_scope + ["home"], how="inner")
    grid = grid.merge(pairs, on=SCOPE + ["home", "workplace"], how="left")
    zero_allowed = (grid["status"] == "available") & (grid["unresolved_people"] == 0)
    grid.loc[zero_allowed, "model_people"] = grid.loc[zero_allowed, "model_people"].fillna(0.0)
    means = average_complete_replications(grid, result_scope + ["home", "workplace"], ["model_people"])
    means = means.rename(columns={"model_people_replications": "n_replications"})
    means = means.drop(columns="total_replications").merge(reference["pairs"], on=["home", "workplace"], how="left")
    means = means.merge(reference["coverage"][["home", "reference_people", "unresolved_people"]].rename(columns={"reference_people": "reference_total", "unresolved_people": "reference_unresolved"}), on="home", how="left")
    missing_reference = means["reference_people"].isna() & means["reference_total"].notna() & (means["reference_unresolved"] == 0)
    means.loc[missing_reference, "reference_people"] = 0.0
    means["gap"] = means["model_people"] - means["reference_people"]
    means["reference_share"] = means["reference_people"] / means["reference_total"]
    means["model_share"] = means["model_people"] / means["home"].map(employment["active_pop"])
    # Use the same reference and denominator for each replication.
    pairs = pairs.merge(reference["pairs"], on=["home", "workplace"], how="left")
    pairs = pairs.merge(reference["coverage"][["home", "reference_people", "unresolved_people"]].rename(
        columns={"reference_people": "reference_total", "unresolved_people": "reference_unresolved"}
    ), on="home", how="left")
    known_zero = pairs["reference_people"].isna() & pairs["reference_total"].notna() & (pairs["reference_unresolved"] == 0)
    pairs.loc[known_zero, "reference_people"] = 0.0
    pairs["reference_share"] = pairs["reference_people"] / pairs["reference_total"]
    pairs["model_share"] = pairs["model_people"] / pd.to_numeric(pairs["home"].map(employment["active_pop"]))
    return {"pairs": means, "per_replication": pairs, "coverage": coverage, "reference": reference}


def complete_inner_local_admin_units(zones):
    """Select full residential units whose modeled zones are all inner zones."""
    required = {"local_admin_unit_id", "is_inner_zone", "weight"}
    if not required.issubset(zones.columns):
        raise ValueError("Default workplace selection needs zone IDs, inner-zone flags and weights.")
    units = zones.groupby("local_admin_unit_id", dropna=True).agg(
        all_inner=("is_inner_zone", lambda values: values.fillna(False).all()),
        weight=("weight", lambda values: values.sum(min_count=len(values))),
    )
    complete = set(units.index[units["all_inner"] & units["weight"].between(0.999999, 1.000001)])
    selected = set()
    for unit in complete:
        home = commune(unit)
        if home is None or not home.startswith(("fr-", "ch-")):
            continue
        arrondissements = {"fr-" + code for code, parent in ARRONDISSEMENTS.items() if "fr-" + parent == home}
        if not arrondissements or home in complete or arrondissements.issubset(complete):
            selected.add(home)
    if not selected:
        raise ValueError("No complete French or Swiss local admin units are represented in the inner zones.")
    return tuple(sorted(selected))


class EstimatedWorkplaces(InMemoryAsset):
    """Estimate a workplace distribution from a model and complete communes."""

    def __init__(self, model, home_local_admin_unit_ids):
        model._validate_model_scope()
        homes = None if home_local_admin_unit_ids is None else tuple(sorted(set(home_local_admin_unit_ids)))
        french = tuple(code for code in (homes or ()) if isinstance(code, str) and code.startswith("fr-"))
        swiss = tuple(code for code in (homes or ()) if isinstance(code, str) and re.fullmatch(r"ch-[0-9]{1,4}", code) and code != "ch-7777")
        if homes is not None and (not homes or len(french) + len(swiss) != len(homes)):
            raise ValueError("Select complete French or Swiss commune IDs.")
        reference = FrenchUsualWorkplaces(french) if french else None
        swiss_reference = SwissWorkplaceReference(swiss) if swiss else None
        zones = model.population.transport_zones
        if zones.inputs.get("cutout_geometries") is not None:
            raise ValueError("Workplace estimates require complete communes; transport zones have a cutout.")
        plans = model._planner._table_builder.plan_steps(steps="last")
        demand = model._planner._table_builder.demand_groups(steps="last")
        super().__init__({"version": 2, "plans": plans, "demand": demand, "zones": zones,
                          "employment": FrenchWorkOpportunities() if french or homes is None else None, "reference": reference,
                          "swiss_reference": swiss_reference, "homes": homes, "french": french, "swiss": swiss})

    def create_and_get_asset(self):
        zones = self.zones._get().drop(columns="geometry", errors="ignore")
        homes = self.homes if self.homes is not None else complete_inner_local_admin_units(zones)
        french = tuple(code for code in homes if code.startswith("fr-"))
        swiss = tuple(code for code in homes if code.startswith("ch-"))
        for home in homes:
            expected = {"fr-" + code for code, parent in ARRONDISSEMENTS.items() if "fr-" + parent == home}
            present = set(zones["local_admin_unit_id"])
            if expected and home not in present and not expected.issubset(present):
                raise ValueError(f"{home} requires all its arrondissements in the transport zones.")
        if "weight" in zones.columns:
            fractions = zones.groupby("local_admin_unit_id")["weight"].sum()
            for home in homes:
                members = [code for code in fractions.index if commune(code) == home]
                if any(fractions[code] < 0.999999 for code in members):
                    raise ValueError(f"{home} has only part of a commune in the transport zones.")
        plans = self.plans._get()
        demand = self.demand._get()
        plans = add_demand_group_columns(plans, demand, ["home_zone_id"])
        columns = SCOPE + ["demand_group_id", "demand_subgroup_id", "activity_seq_id", "time_seq_id", "dest_seq_id", "mode_seq_id", "home_zone_id", "activity", "to", "n_persons", "duration", "seq_step_index"]
        plans = plans.filter(pl.col("activity") == "work").select(columns)
        plan_frame = plans.collect().to_pandas()
        demand_frame = demand.collect().to_pandas()
        # Select and map work stops once for both national comparisons.
        prepared = prepare_activity_stops(plan_frame, zones, "work")
        outputs = []
        if french:
            _, employment = self.employment._get()
            reference = self.reference if self.reference is not None else FrenchUsualWorkplaces(french)
            outputs.append(estimate_workplaces(prepared, demand_frame, employment, reference._get(), french))
        if swiss:
            reference = self.swiss_reference if self.swiss_reference is not None else SwissWorkplaceReference(swiss)
            outputs.append(estimate_swiss_workplaces(prepared, demand_frame, reference._get(), swiss))
        # Keep the same columns and reference structure for one or both countries.
        columns = {
            "pairs": SCOPE[:-1] + ["home", "workplace", "country", "count_basis", "reference_people", "model_people", "reference_share", "model_share", "n_replications", "reference_total", "reference_unresolved", "gap"],
            "per_replication": SCOPE + ["home", "workplace", "country", "count_basis", "reference_people", "model_people", "reference_share", "model_share", "comparable"],
            "coverage": SCOPE + ["home", "country", "count_basis", "status", "work_sample_weight", "employed_residents", "reference_total", "unresolved_people", "covered_weight", "unmatched_swiss_weight", "unresolved_weight", "domestic_weight", "foreign_weight", "unmatched_swiss_share", "foreign_share"],
        }
        result = {}
        for name, schema in columns.items():
            frames = []
            for item in outputs:
                frame = item[name].copy()
                frame["country"] = frame["home"].str[:2] if "home" in frame else pd.Series(dtype="object")
                frame["count_basis"] = frame["country"].map({"fr": "employed_residents", "ch": "domestic_reference"})
                frames.append(frame.reindex(columns=schema))
            result[name] = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=schema)
        result["reference"] = {country: item["reference"] for country, item in zip(
            (["fr"] if french else []) + (["ch"] if swiss else []), outputs
        )}
        return result
