"""Compare Swiss domestic workplace categories with published BFS 2020 flows."""

import os
import pathlib
import pandas as pd

from mobility.activities.work.swiss_workbook import load_swiss_workplace_workbook
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.activities.work.usual_workplaces import ARRONDISSEMENTS

from mobility.activities.work.workplace_plans import SCOPE, longest_work_stops

def _commune(code):
    if not isinstance(code, str):
        return None
    return "fr-" + ARRONDISSEMENTS.get(code[3:], code[3:]) if code.startswith("fr-") else code


def swiss_reference(frame, homes):
    """Keep numeric pools and suppressed cells, and build 2020 canton lookup."""
    if 2020 not in frame.columns:
        raise ValueError("The Swiss workplace workbook has no 2020 column.")
    data = frame.iloc[:, [0, 2, 4, 6]].copy()
    data["value"] = frame[2020]
    data.columns = ["home_canton", "home_code", "work_canton", "work_code", "value"]
    for col in ["home_canton", "home_code", "work_canton", "work_code"]:
        data[col] = pd.to_numeric(data[col], errors="coerce").astype("Int64")
    data = data.dropna(subset=["home_canton", "home_code", "work_canton", "work_code"])
    locations = pd.concat([
        data[["home_code", "home_canton"]].rename(columns={"home_code": "code", "home_canton": "canton"}),
        data[["work_code", "work_canton"]].rename(columns={"work_code": "code", "work_canton": "canton"}),
    ]).drop_duplicates()
    locations = locations[(locations["code"] != 7777) & (locations["canton"] != 77)]
    if locations.groupby("code")["canton"].nunique().gt(1).any():
        raise ValueError("The BFS workbook assigns a municipality to more than one canton.")
    cantons = dict(zip("ch-" + locations["code"].astype(str), locations["canton"].astype(int)))
    data["home"] = "ch-" + data["home_code"].astype(str)
    data = data[data["home"].isin(homes)].copy()
    data["workplace"] = "ch-" + data["work_code"].astype(str)
    pool = data["work_code"] == 7777
    data.loc[pool, "workplace"] = "ch-other-municipalities-" + data.loc[pool, "work_canton"].astype(str)
    data.loc[pool & (data["work_canton"] == 77), "workplace"] = "ch-other-cantons"
    data["reference_people"] = pd.to_numeric(data["value"], errors="coerce")
    data["is_pool"] = pool
    return data[["home", "workplace", "work_canton", "reference_people", "is_pool"]], cantons


class SwissWorkplaceReference(InMemoryAsset):
    """Published 2020 domestic counts and destination disclosure categories."""

    def __init__(self, homes):
        super().__init__({"homes": tuple(homes), "version": 1})

    def create_and_get_asset(self):
        folder = pathlib.Path(os.environ["MOBILITY_PACKAGE_DATA_FOLDER"]) / "bfs"
        return swiss_reference(load_swiss_workplace_workbook(folder), self.homes)


def estimate_swiss_workplaces(plan_steps, demand_groups, zones, reference, homes):
    """Compare model domestic shares to published per-origin BFS categories."""
    published, cantons = reference
    zone_codes = zones.set_index("transport_zone_id")["local_admin_unit_id"].map(_commune)
    zone_codes.index = zone_codes.index.astype(str)
    work = longest_work_stops(plan_steps)
    work["home"] = work["home_zone_id"].astype(str).map(zone_codes)
    work["destination"] = work["to"].astype(str).map(zone_codes)
    work = work[work["home"].isin(homes)]
    results = []
    coverage_rows = []
    scopes = demand_groups[SCOPE].drop_duplicates().to_dict("records")
    for scope in scopes:
        for home in homes:
            mask = (work["home"] == home)
            for key, value in scope.items():
                mask &= work[key] == value
            sample = work[mask].copy()
            source = published[published["home"] == home].copy()
            pool_missing = source[source["is_pool"] & source["reference_people"].isna()]
            # X individual cells are included in the disclosure pools, not extra people.
            other_cantons = source[(source["workplace"] == "ch-other-cantons") & source["reference_people"].notna()]
            pools_covered = pool_missing.empty or (not other_cantons.empty and not (pool_missing["workplace"] == "ch-other-cantons").any())
            numeric_pools = set(source.loc[source["is_pool"] & source["reference_people"].notna(), "workplace"])
            suppressed_individuals = source[~source["is_pool"] & source["reference_people"].isna()]
            individuals_covered = all(
                f"ch-other-municipalities-{int(canton)}" in numeric_pools or "ch-other-cantons" in numeric_pools
                for canton in suppressed_individuals["work_canton"]
            )
            reference_total = source["reference_people"].sum() if len(source) and pools_covered and individuals_covered else float("nan")
            categories = dict(zip(source["workplace"], source["reference_people"]))
            total_weight = sample["n_persons"].sum()
            foreign_weight = sample.loc[sample["destination"].notna() & ~sample["destination"].str.startswith("ch-", na=False), "n_persons"].sum()
            def category(destination):
                if not isinstance(destination, str) or not destination.startswith("ch-"):
                    return None
                if destination in categories and pd.notna(categories[destination]):
                    return destination
                canton = cantons.get(destination)
                if canton is None:
                    return None
                pool = f"ch-other-municipalities-{canton}"
                if pool in categories and pd.notna(categories[pool]):
                    return pool
                if "ch-other-cantons" in categories and pd.notna(categories["ch-other-cantons"]):
                    return "ch-other-cantons"
                return None
            sample["category"] = sample["destination"].map(category)
            covered = sample[sample["category"].notna()]
            covered_weight = covered["n_persons"].sum()
            domestic_weight = sample.loc[sample["destination"].str.startswith("ch-", na=False), "n_persons"].sum()
            unmatched_swiss = domestic_weight - covered_weight
            unresolved_weight = total_weight - foreign_weight - domestic_weight
            status = "available"
            if home not in zone_codes.values:
                status = "missing_home_zones"
            elif not len(source) or pd.isna(reference_total):
                status = "missing_reference_total"
            elif domestic_weight <= 0:
                status = "no_work_distribution"
            coverage_rows.append({**scope, "home": home, "status": status, "reference_total": reference_total,
                                  "work_sample_weight": total_weight, "covered_weight": covered_weight,
                                  "unmatched_swiss_weight": unmatched_swiss, "unresolved_weight": unresolved_weight,
                                  "domestic_weight": domestic_weight, "foreign_weight": foreign_weight,
                                  "unmatched_swiss_share": unmatched_swiss / domestic_weight if domestic_weight else float("nan"),
                                  "foreign_share": foreign_weight / total_weight if total_weight else float("nan")})
            weights = covered.groupby("category")["n_persons"].sum()
            for _, row in source.iterrows():
                name, ref = row["workplace"], row["reference_people"]
                # Suppressed individual rows stay visible but do not become independent categories.
                weight = weights.get(name, 0.0)
                model = reference_total * weight / domestic_weight if status == "available" and pd.notna(ref) else float("nan")
                results.append({**scope, "home": home, "workplace": name, "reference_people": ref,
                                "model_people": model, "model_share": weight / domestic_weight if domestic_weight > 0 and pd.notna(ref) else float("nan"),
                                "reference_share": ref / reference_total if pd.notna(reference_total) and reference_total else float("nan"),
                                "comparable": unmatched_swiss == 0 and unresolved_weight == 0})
    pairs = pd.DataFrame(results)
    coverage = pd.DataFrame(coverage_rows)
    if pairs.empty:
        return {"pairs": pairs, "per_replication": pairs, "coverage": coverage, "reference": {"pairs": published, "metadata": {"source": "BFS AVS-STATPOP-STATENT", "year": 2020, "role": "reference", "boundary": "2020-10-18", "unit": "people"}}}
    per_replication = pairs.copy()
    groups = ["scenario", "sensitivity_case", "day_type", "home", "workplace"]
    averaged = pairs.groupby(groups, dropna=False).agg(reference_people=("reference_people", "first"), model_people=("model_people", "mean"), reference_share=("reference_share", "first"), model_share=("model_share", "mean"), n_replications=("model_people", "count"), share_replications=("model_share", "count"), total_replications=("replication", "size"), comparable=("comparable", "all")).reset_index()
    averaged.loc[averaged["n_replications"] != averaged["total_replications"], "model_people"] = float("nan")
    averaged.loc[averaged["share_replications"] != averaged["total_replications"], "model_share"] = float("nan")
    averaged["gap"] = (averaged["model_people"] - averaged["reference_people"]).where(averaged["comparable"])
    return {"pairs": averaged.drop(columns=["total_replications", "share_replications", "comparable"]), "per_replication": per_replication, "coverage": coverage, "reference": {"pairs": published, "metadata": {"source": "BFS AVS-STATPOP-STATENT", "year": 2020, "role": "reference", "boundary": "2020-10-18", "unit": "people"}}}
