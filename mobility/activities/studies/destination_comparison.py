"""Compare modeled study-stop shares with MOBSCO residence-to-study flows."""

import re

import pandas as pd
import polars as pl

from mobility.activities.studies.countries.france import FrenchStudyFlows
from mobility.activities.work.estimated_workplaces import complete_inner_local_admin_units
from mobility.activities.work.usual_workplaces import ARRONDISSEMENTS
from mobility.activities.work.workplace_plans import SCOPE, average_complete_replications, commune, prepare_activity_stops
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.trips.group_day_trips.results.assets.person_metrics import add_demand_group_columns


def compare_study_destinations(plans, demand, zones, flows, homes):
    """Compare shares within each home; unknown destinations prevent gaps."""
    study, zone_codes = prepare_activity_stops(plans, zones, "studies")
    # Keep weights excluded before home selection visible to the modeller.
    study["unassigned_home_weight"] = study["n_persons"].where(study["home"].isna(), 0.0)
    study["outside_selected_home_weight"] = study["n_persons"].where(study["home"].notna() & ~study["home"].isin(homes), 0.0)
    excluded_homes = study.groupby(SCOPE, dropna=False)[["unassigned_home_weight", "outside_selected_home_weight"]].sum().reset_index()
    study = study[study["home"].isin(homes)]
    source = flows[flows["local_admin_unit_id_from"].isin(homes)].copy()
    source["home"] = source["local_admin_unit_id_from"].map(commune)
    source["destination"] = source["local_admin_unit_id_to"].map(commune)
    valid = source["destination"].str.fullmatch(r"fr-(?:\d{5}|2[AB]\d{3})", na=False) & ~source["destination"].isin(["fr-00000", "fr-99999"])
    source.loc[~valid, "destination"] = None
    scopes = demand[SCOPE].drop_duplicates()
    coverage = scopes.merge(pd.DataFrame({"home": list(homes)}), how="cross")
    model_total = study.groupby(SCOPE + ["home"], dropna=False)["n_persons"].sum().rename("model_weight").reset_index()
    model_unknown = study[study["destination"].isna()].groupby(SCOPE + ["home"], dropna=False)["n_persons"].sum().rename("model_unresolved").reset_index()
    coverage = coverage.merge(model_total, on=SCOPE + ["home"], how="left").merge(model_unknown, on=SCOPE + ["home"], how="left")
    coverage[["model_weight", "model_unresolved"]] = coverage[["model_weight", "model_unresolved"]].fillna(0.0)
    totals = source.groupby("home")["n_students"].sum().rename("reference_weight")
    unknown = source[source["destination"].isna()].groupby("home")["n_students"].sum().rename("reference_unresolved")
    outside = source[source["destination"].notna() & ~source["destination"].isin(zone_codes.values)]
    outside = outside.groupby("home")["n_students"].sum().rename("reference_outside_model")
    coverage = coverage.merge(totals, on="home", how="left").merge(unknown, on="home", how="left").merge(outside, on="home", how="left")
    coverage.loc[coverage["reference_weight"].notna(), "reference_outside_model"] = coverage.loc[coverage["reference_weight"].notna(), "reference_outside_model"].fillna(0.0)
    coverage.loc[coverage["reference_weight"].notna(), "reference_unresolved"] = coverage.loc[coverage["reference_weight"].notna(), "reference_unresolved"].fillna(0.0)
    coverage["status"] = "available"
    coverage.loc[coverage["reference_weight"].isna() | (coverage["reference_weight"] <= 0), "status"] = "missing_reference"
    coverage.loc[coverage["model_weight"] <= 0, "status"] = "no_study_distribution"
    coverage.loc[~coverage["home"].isin(zone_codes.values), "status"] = "missing_home_zones"
    model = study.dropna(subset=["destination"]).groupby(SCOPE + ["home", "destination"], dropna=False)["n_persons"].sum().rename("model_people").reset_index()
    reference = source.dropna(subset=["destination"]).groupby(["home", "destination"])["n_students"].sum().rename("reference_people").reset_index()
    result_scope = SCOPE[:-1]
    destinations = pd.concat([model[result_scope + ["home", "destination"]], scopes[result_scope].drop_duplicates().merge(reference[["home", "destination"]], how="cross")]).drop_duplicates()
    rows = coverage.merge(destinations, on=result_scope + ["home"], how="inner").merge(model, on=SCOPE + ["home", "destination"], how="left").merge(reference, on=["home", "destination"], how="left")
    rows["destination_in_model"] = rows["destination"].isin(zone_codes.values)
    model_complete = (rows["home"].isin(zone_codes.values) & (rows["model_weight"] > 0)
                      & (rows["model_unresolved"] == 0) & rows["destination_in_model"])
    ref_complete = rows["reference_weight"].notna() & (rows["reference_unresolved"] == 0)
    rows.loc[model_complete, "model_people"] = rows.loc[model_complete, "model_people"].fillna(0.0)
    rows.loc[ref_complete, "reference_people"] = rows.loc[ref_complete, "reference_people"].fillna(0.0)
    rows["model_share"] = (rows["model_people"] / rows["model_weight"]).where(model_complete)
    rows["reference_share"] = (rows["reference_people"] / rows["reference_weight"]).where(rows["reference_weight"] > 0)
    groups = result_scope + ["home", "destination"]
    means = average_complete_replications(rows, groups, ["model_share", "reference_share"])
    means["destination_in_model"] = means["destination"].isin(zone_codes.values)
    # Unknown source destinations prevent a complete comparison, even though
    # the published share of each known destination remains useful.
    means["gap_pp"] = (100 * (means["model_share"] - means["reference_share"])).where(
        means["home"].map(unknown).fillna(0.0) == 0
    )
    return {"pairs": means, "per_replication": rows, "coverage": coverage, "excluded_homes": excluded_homes,
            "metadata": {"source": "INSEE MOBSCO", "year": 2020, "role": "reference", "unit": "weighted enrolled residents", "model_denominator": "weighted residents with a study stop on the simulated day", "independence": "Study inputs use related sources; this comparison is not fully independent."}}


class StudyDestinationComparison(InMemoryAsset):
    """Compare complete French home communes with their MOBSCO destinations."""

    def __init__(self, model, home_local_admin_unit_ids):
        model._validate_model_scope()
        homes = None if home_local_admin_unit_ids is None else tuple(sorted(set(home_local_admin_unit_ids)))
        if homes is not None and (not homes or any(not isinstance(x, str) or not re.fullmatch(r"fr-(?:\d{5}|2[AB]\d{3})", x) or x[3:] in ARRONDISSEMENTS for x in homes)):
            raise ValueError("Select complete French communes, for example fr-87085.")
        zones = model.population.transport_zones
        if zones.inputs.get("cutout_geometries") is not None:
            raise ValueError("Study destination comparisons require complete communes; transport zones have a cutout.")
        super().__init__({"version": 2, "homes": homes, "zones": zones, "reference": FrenchStudyFlows(),
                          "plans": model._planner._table_builder.plan_steps(steps="last"),
                          "demand": model._planner._table_builder.demand_groups(steps="last")})

    def create_and_get_asset(self):
        zones = self.zones._get().drop(columns="geometry", errors="ignore")
        homes = self.homes if self.homes is not None else tuple(x for x in complete_inner_local_admin_units(zones) if x.startswith("fr-"))
        if not homes:
            raise ValueError("No complete French communes are represented in the inner zones.")
        fractions = zones.groupby("local_admin_unit_id")["weight"].sum()
        for home in homes:
            members = [x for x in fractions.index if commune(x) == home]
            expected = {"fr-" + code for code, parent in ARRONDISSEMENTS.items() if "fr-" + parent == home}
            if expected and home not in members and not expected.issubset(members):
                raise ValueError(f"{home} requires all its arrondissements in the transport zones.")
            if any(fractions[x] < 0.999999 for x in members):
                raise ValueError(f"{home} has only part of a commune in the transport zones.")
        plans = add_demand_group_columns(self.plans._get(), self.demand._get(), ["home_zone_id"])
        columns = SCOPE + ["demand_group_id", "demand_subgroup_id", "activity_seq_id", "time_seq_id", "dest_seq_id", "mode_seq_id", "home_zone_id", "activity", "to", "n_persons", "duration", "seq_step_index"]
        plans = plans.filter(pl.col("activity") == "studies").select(columns).collect().to_pandas()
        return compare_study_destinations(plans, self.demand._get().collect().to_pandas(), zones, self.reference._get(), homes)
