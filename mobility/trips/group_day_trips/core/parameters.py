from __future__ import annotations

from enum import Enum
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


class BehaviorChangeScope(str, Enum):
    """Highest adaptation layer allowed during one behavior-change phase."""

    FULL_REPLANNING = "full_replanning"
    DESTINATION_REPLANNING = "destination_replanning"
    MODE_REPLANNING = "mode_replanning"
    NO_TRANSITIONS = "no_transitions"


class BehaviorChangePhase(BaseModel):
    """Behavior-change phase applied from ``start_step`` onward."""

    model_config = ConfigDict(extra="forbid")

    @model_validator(mode="before")
    @classmethod
    def explain_renamed_start_iteration(cls, data):
        if isinstance(data, dict) and "start_iteration" in data:
            raise ValueError("`start_iteration` was renamed to `start_step` in BehaviorChangePhase.")
        return data

    start_step: Annotated[
        int,
        Field(
            ge=1,
            title="Start step",
            description="First simulation step where this behavior-change phase applies.",
        ),
    ]
    scope: Annotated[
        BehaviorChangeScope,
        Field(
            title="Behavior change scope",
            description=(
                "Highest adaptation layer allowed during the phase. "
                "`full_replanning` resamples motive, destination, and mode "
                "sequences. `destination_replanning` keeps each currently "
                "occupied non-stay-home motive sequence fixed and resamples "
                "destination plus mode sequences. `mode_replanning` keeps each "
                "currently occupied non-stay-home motive and destination "
                "sequence fixed and resamples mode sequences only. "
                "`no_transitions` refreshes costs and utility without sampling "
                "new plans or changing feasible occupied plans. An infeasible "
                "plan can move to an existing feasible alternative or stay home. "
                "Stay-home is frozen in restricted phases."
            ),
        ),
    ]


class GroupDayTripsRunParameters(BaseModel):
    """Run length, cost refresh, and stochastic replication settings."""

    model_config = ConfigDict(extra="forbid")

    @model_validator(mode="before")
    @classmethod
    def explain_renamed_iteration_settings(cls, data):
        if isinstance(data, dict):
            for old, new in (
                ("n_iterations", "n_steps"),
                ("n_iter_per_cost_update", "n_steps_per_cost_update"),
            ):
                if old in data:
                    raise ValueError(f"`{old}` was renamed to `{new}` in GroupDayTripsRunParameters.")
        return data

    n_steps: Annotated[
        int,
        Field(
            default=1,
            ge=1,
            title="Number of simulation steps",
            description=(
                "Number of simulation steps used to compute the population "
                "trips."
            ),
        ),
    ]
    n_steps_per_cost_update: Annotated[
        int,
        Field(
            default=3,
            ge=0,
            title="Travel costs update period",
            description=(
                "The simulation updates travel costs every n_steps_per_cost_update "
                "steps. Set it to zero to ignore congestion feedback."
            ),
        ),
    ]
    seed: Annotated[
        int,
        Field(
            default=0,
            ge=0,
            title="Simulation seed",
            description="Seed used to get reproducible stochastic simulation steps.",
        ),
    ]
    n_replications: Annotated[
        int,
        Field(
            default=1,
            ge=1,
            title="Number of stochastic replications",
            description="Number of repeated model runs for the same scenario.",
        ),
    ]
    seeds: Annotated[
        list[int] | None,
        Field(
            default=None,
            title="Replication seeds",
            description="Optional list of seeds, one per stochastic replication.",
        ),
    ]

    @model_validator(mode="before")
    @classmethod
    def infer_replications_from_seeds(cls, data):
        """A supplied list of seeds defines the number of runs unless specified."""
        if isinstance(data, dict) and data.get("seeds") is not None and "n_replications" not in data:
            data = {**data, "n_replications": len(data["seeds"])}
        return data

    @model_validator(mode="after")
    def validate_replication_seeds(self) -> "GroupDayTripsRunParameters":
        """Validate single-run and multi-run seed settings."""
        if self.seeds is not None:
            if self.seed != 0:
                raise ValueError("Use either seed or seeds, not both.")
            if len(self.seeds) != self.n_replications:
                raise ValueError(
                    "GroupDayTripsRunParameters.seeds should contain one seed per replication."
                )
            if any(seed < 0 for seed in self.seeds):
                raise ValueError(
                    "GroupDayTripsRunParameters.seeds values should be greater than or equal to 0."
                )

        if self.seed != 0 and self.n_replications != 1:
            raise ValueError(
                "GroupDayTripsRunParameters.seed is the single-replication seed. "
                "Use GroupDayTripsRunParameters.seeds when n_replications is greater than 1."
            )

        return self

    def seed_for_replication(self, replication: int) -> int:
        """Return the seed used by one stochastic replication."""
        if replication < 0 or replication >= self.n_replications:
            raise ValueError("replication should be between 0 and n_replications - 1.")
        if self.seeds is not None:
            return self.seeds[replication]
        if self.n_replications == 1:
            return self.seed
        return replication

    def with_replication(self, replication: int) -> "GroupDayTripsRunParameters":
        """Return single-replication run parameters for one replication."""
        data = self.model_dump(mode="python")
        data.update(
            seed=self.seed_for_replication(replication),
            n_replications=1,
            seeds=None,
        )
        return self.__class__.model_validate(data)


class GroupDayTripsPeriodParameters(BaseModel):
    """Reporting-period settings."""

    model_config = ConfigDict(extra="forbid")

    weekday_weight: Annotated[
        float,
        Field(
            default=5.0 / 7.0,
            gt=0.0,
            title="Weekday result weight",
            description="Weight used when weekday and weekend results are combined.",
        ),
    ]
    weekend_weight: Annotated[
        float,
        Field(
            default=2.0 / 7.0,
            gt=0.0,
            title="Weekend result weight",
            description="Weight used when weekday and weekend results are combined.",
        ),
    ]
    annual_weight: Annotated[
        float,
        Field(
            default=365.0,
            gt=0.0,
            title="Annual result weight",
            description="Number of days used to scale typical-day results to a year.",
        ),
    ]


class GroupDayTripsOutputParameters(BaseModel):
    """Settings for optional saved simulation outputs."""

    model_config = ConfigDict(extra="forbid")

    record_step_metrics: Annotated[
        bool,
        Field(default=False, title="Record step diagnostics", description=(
            "Save loss, entropy, and other diagnostics at every simulation step. "
            "Requests for step history also record the steps they compute."
        )),
    ]

    @model_validator(mode="before")
    @classmethod
    def explain_renamed_iteration_events(cls, data):
        if isinstance(data, dict) and "cache_iteration_events" in data:
            raise ValueError("`cache_iteration_events` was renamed to `cache_step_events` in GroupDayTripsOutputParameters.")
        return data

    cache_step_events: Annotated[
        bool,
        Field(
            default=False,
            title="Cache step events",
            description=(
                "Whether to cache detailed transition events for each model "
                "step and include them in the final transitions output."
            ),
        ),
    ]
    checkpoint_each_step: Annotated[
        bool,
        Field(
            default=False,
            title="Save step checkpoints",
            description=(
                "Whether to save the minimal changing state after each step "
                "so a later run can resume from the latest completed step. "
                "When disabled, intermediate run states stay in memory and are "
                "not saved as restart points."
            ),
        ),
    ]


class GroupDayTripsBehaviorChangeParameters(BaseModel):
    """Behavior-change policy for simulation steps."""

    model_config = ConfigDict(extra="forbid")

    phases: Annotated[
        list[BehaviorChangePhase] | None,
        Field(
            default=None,
            title="Behavior change phases",
            description=(
                "Optional adaptation policy for each step. If omitted, all "
                "steps use full replanning."
            ),
        ),
    ]

    @model_validator(mode="after")
    def validate_phases(self) -> "GroupDayTripsBehaviorChangeParameters":
        """Ensure phase definitions are sorted and non-overlapping."""
        if self.phases is None:
            return self

        start_iterations = [phase.start_step for phase in self.phases]
        if start_iterations != sorted(start_iterations):
            raise ValueError(
                "GroupDayTripsBehaviorChangeParameters.phases must be sorted by start_step."
            )
        if len(start_iterations) != len(set(start_iterations)):
            raise ValueError(
                "GroupDayTripsBehaviorChangeParameters.phases cannot define the same start_step twice."
            )
        return self

    def scope_at(self, iteration: int) -> BehaviorChangeScope:
        """Return the active behavior-change scope for one iteration."""
        if self.phases is None:
            return BehaviorChangeScope.FULL_REPLANNING

        active_phase = None
        for phase in self.phases:
            if phase.start_step > iteration:
                break
            active_phase = phase

        if active_phase is None:
            return BehaviorChangeScope.FULL_REPLANNING
        return active_phase.scope


class GroupDayTripsActivitySequenceParameters(BaseModel):
    """Settings used when sampling activity sequences."""

    model_config = ConfigDict(extra="forbid")

    k_activity_sequences: Annotated[
        int | None,
        Field(
            default=3,
            ge=1,
            title="Number of schedule draws",
            description=(
                "Number of timed survey schedule draws per activity profile in "
                "each home zone during full replanning. Each profile draws with "
                "replacement from its compatible schedules, using survey weights. "
                "Set to None to keep every eligible schedule."
            ),
        ),
    ]
    activity_support_threshold: Annotated[
        float,
        Field(
            default=0.02,
            ge=0.0,
            le=1.0,
            title="Activity support threshold",
            description=(
                "Minimum survey-weighted share of a CSP that must take part in an "
                "activity for that activity to be included in its allowed set."
            ),
        ),
    ]


class GroupDayTripsDestinationSequenceParameters(BaseModel):
    """Settings used when sampling destination sequences."""

    model_config = ConfigDict(extra="forbid")

    sampling_method: Literal["radiation", "utility"] = Field(
        default="radiation",
        title="Destination sampling method",
        description="Use radiation or an approximate utility based on the fastest and cheapest travel options.",
    )

    k_destination_sequences: Annotated[
        int,
        Field(
            default=3,
            ge=1,
            title="Destination sequences per activity sequence",
            description=(
                "Number of destination sequence draws generated for each sampled "
                "activity sequence and utility profile present in its home zone."
            ),
        ),
    ]

    alpha: Annotated[
        float,
        Field(
            default=0.5,
            ge=0.0,
            title="Chain cost weighting",
            description="Weight of the chain cost used to penalize intermediate destination options.",
        ),
    ]
    refresh_active_mode_alternatives: Annotated[
        bool,
        Field(
            default=False,
            title="Refresh active mode alternatives",
            description="Whether to append active destination chains to the step's candidates.",
        ),
    ]
    dest_prob_cutoff: Annotated[
        float,
        Field(
            default=0.99,
            gt=0.0,
            le=1.0,
            title="Destination probability distribution cutoff",
            description="Cutoff used to prune less probable destinations.",
        ),
    ]
    cost_uncertainty_sd: Annotated[
        float,
        Field(
            default=1.0,
            gt=0.0,
            title="Standard deviation of travel cost estimates",
            description="Standard deviation used to spread destination opportunities around OD point costs.",
        ),
    ]


class GroupDayTripsModeSequenceParameters(BaseModel):
    """Settings used when searching mode sequences."""

    model_config = ConfigDict(extra="forbid")

    k_mode_sequences: Annotated[
        int,
        Field(
            default=3,
            ge=1,
            title="Number of mode combinations",
            description="Number of mode combinations considered for one destination sequence.",
        ),
    ]
    mode_sequence_search_parallel: Annotated[
        bool,
        Field(
            default=True,
            title="Parallel mode-sequence search",
            description="Set to False to debug or for small simulations.",
        ),
    ]
    use_rust_mode_sequence_search: Annotated[
        bool,
        Field(
            default=False,
            title="Use Rust mode-sequence search backend",
            description="Whether to use the in-process Rust backend for top-k mode sequence search.",
        ),
    ]


class GroupDayTripsDemandGroupParameters(BaseModel):
    """Settings used to split large demand groups into smaller subgroups."""

    model_config = ConfigDict(extra="forbid")

    max_persons_per_demand_subgroup: Annotated[
        int | None,
        Field(
            default=None,
            ge=1,
            title="Maximum persons per demand subgroup",
            description=(
                "Optional maximum represented persons per demand subgroup. "
                "Large groups are split into deterministic subgroups so plan "
                "choice can allocate their members across the shared candidates."
            ),
        ),
    ]


class GroupDayTripsPlanUpdateParameters(BaseModel):
    """Settings used when updating day-to-day plans."""

    model_config = ConfigDict(extra="forbid")

    @model_validator(mode="before")
    @classmethod
    def explain_renamed_step_settings(cls, data):
        if isinstance(data, dict):
            if "n_warmup_iterations" in data:
                raise ValueError("`n_warmup_iterations` was renamed to `n_warmup_steps`.")
            if "plan_probability_pruning_min_iteration" in data:
                raise ValueError(
                    "`plan_probability_pruning_min_iteration` was replaced by "
                    "`plan_pruning_start_step`; review `min_plan_persons` because pruning now "
                    "uses the number of represented people rather than transition probability."
                )
            if "plan_probability_pruning_retained_share" in data:
                raise ValueError(
                    "`plan_probability_pruning_retained_share` was replaced by `min_plan_persons`; "
                    "the new setting uses the number of represented people rather than a probability share."
                )
        return data

    n_warmup_steps: Annotated[
        int,
        Field(
            default=1,
            ge=0,
            title="Candidate memory warm-up steps",
            description="Number of initial steps where inactive candidate plans are not removed.",
        ),
    ]
    max_inactive_age: Annotated[
        int,
        Field(
            default=2,
            ge=0,
            title="Maximum inactive candidate-plan age",
            description=(
                "Number of steps an unused physical plan stays in the shared pool. "
                "Generation or use in any scenario refreshes it for that replication."
            ),
        ),
    ]
    min_activity_time_constant: Annotated[
        float,
        Field(
            default=1.0,
            ge=0.0,
            title="Minimum activity time coefficient",
            description="Coefficient used to compute the minimum useful duration of an activity.",
        ),
    ]
    update_plan_timings_from_modeled_travel_times: Annotated[
        bool,
        Field(
            default=False,
            title="Update plan timings from modeled travel times",
            description="Whether to adjust plan timings with modeled travel times at each step.",
        ),
    ]
    enable_opportunity_congestion: Annotated[
        bool,
        Field(
            default=True,
            title="Enable opportunity congestion",
            description="Whether destination occupation affects activity utility and destination sampling.",
        ),
    ]
    use_destination_shadow_prices: Annotated[
        bool,
        Field(
            default=False,
            title="Use destination shadow prices",
            description="Whether to use destination shadow prices for opportunity-capacity feedback.",
        ),
    ]
    transition_distance_threshold: Annotated[
        float,
        Field(
            default=float("inf"),
            ge=0.0,
            title="Transition distance threshold",
            description="Maximum plan-distance allowed when a person changes plan.",
        ),
    ]
    enable_transition_distance_model: Annotated[
        bool,
        Field(
            default=False,
            title="Enable transition distance model",
            description="Whether plan distance affects day-to-day plan changes.",
        ),
    ]
    transition_revision_probability: Annotated[
        float,
        Field(
            default=0.3,
            ge=0.0,
            le=1.0,
            title="Transition revision probability",
            description="Share of persons who reconsider their plan at each step.",
        ),
    ]
    transition_logit_scale: Annotated[
        float,
        Field(
            default=1.0,
            ge=0.0,
            title="Plan choice logit scale",
            description=(
                "Scale applied to plan utilities when calculating transition "
                "probabilities and choosing a new plan."
            ),
        ),
    ]
    transition_utility_pruning_delta: Annotated[
        float,
        Field(
            default=3.0,
            ge=0.0,
            title="Transition utility pruning delta",
            description="Maximum utility gap used to keep candidate plans in the transition choice set.",
        ),
    ]
    min_transition_utility_gain: Annotated[
        float,
        Field(
            default=0.0,
            ge=0.0,
            title="Minimum transition utility gain",
            description="Minimum utility improvement needed before a person can change plan.",
        ),
    ]
    transition_distance_friction: Annotated[
        float,
        Field(
            default=0.5,
            ge=0.0,
            title="Transition distance friction",
            description="Penalty applied to larger plan changes when the distance model is enabled.",
        ),
    ]
    plan_embedding_dimension_weights: Annotated[
        list[float] | None,
        Field(
            default=None,
            title="Plan embedding dimension weights",
            description="Optional weights used when computing distances between plans.",
        ),
    ]
    min_plan_persons: Annotated[
        float,
        Field(
            default=1.0,
            ge=0.0,
            title="Minimum persons per plan",
            description="Allocations below this number per demand subgroup and plan are moved to stay home. Set to zero to disable.",
        ),
    ]
    plan_pruning_start_step: Annotated[
        int,
        Field(
            default=2,
            ge=1,
            title="Plan pruning start step",
            description="First step where small plan allocations are moved to stay home.",
        ),
    ]


class GroupDayTripsAdaptiveSearchParameters(BaseModel):
    """Convergence tolerances and safety limits for coordinated scenarios."""

    model_config = ConfigDict(extra="forbid")

    max_search_batches: Annotated[
        int,
        Field(
            default=5,
            ge=1,
            title="Maximum search batches",
            description="Hard limit on candidate generation and allocation batches per inner loop.",
        ),
    ]
    max_shared_candidates: Annotated[
        int | None,
        Field(
            default=None,
            ge=1,
            title="Maximum shared candidate pool size",
            description=(
                "Optional maximum number of distinct complete plans in the shared "
                "pool. Plans active in the current allocation are protected, so "
                "the limit must fit those plans. None keeps every unique plan."
            ),
        ),
    ]
    inner_flow_tolerance: Annotated[
        float,
        Field(
            default=0.01,
            gt=0.0,
            title="Inner OD-mode flow tolerance",
            description=(
                "Maximum normalized root-sum-square change in one scenario's "
                "OD-mode flows for an inner batch to pass."
            ),
        ),
    ]
    inner_base_gap_tolerance: Annotated[
        float,
        Field(
            default=0.01,
            gt=0.0,
            title="Inner scenario-to-base gap tolerance",
            description=(
                "Maximum normalized change in a scenario-to-base OD-mode flow "
                "gap for an inner batch to pass."
            ),
        ),
    ]
    inner_consecutive_passes: Annotated[
        int,
        Field(
            default=2,
            ge=1,
            title="Consecutive passing inner batches",
            description="Number of consecutive passing batches needed for inner-loop convergence.",
        ),
    ]
class GroupDayTripsParameters(BaseModel):
    """Root settings for the grouped day-trips model."""

    model_config = ConfigDict(extra="forbid")

    effort: Literal["low", "medium", "high"] = Field(default="low", exclude=True)

    @model_validator(mode="before")
    @classmethod
    def resolve_effort(cls, data):
        """Fill omitted search settings from the chosen computational budget."""
        if not isinstance(data, dict):
            return data
        data = dict(data)
        presets = {
            "low": (1, 1, 1, 3, 1),
            "medium": (3, 3, 3, 5, 3),
            "high": (6, 5, 5, 8, 5),
        }
        effort = data.get("effort", "low")
        if effort not in presets:
            return data  # Let Pydantic report the invalid value.
        activity, destination, mode, batches, replications = presets[effort]
        defaults = {
            "activity_sequences": {"k_activity_sequences": activity},
            "destination_sequences": {"k_destination_sequences": destination},
            "mode_sequences": {"k_mode_sequences": mode},
            "adaptive_search": {"max_search_batches": batches},
            "run": {"n_replications": replications},
        }
        for name, preset in defaults.items():
            supplied = data.get(name, {})
            if isinstance(supplied, BaseModel):
                supplied = supplied.model_dump(exclude_unset=True)
            if not isinstance(supplied, dict):
                continue
            supplied = dict(supplied)
            if name == "run" and supplied.get("seeds") is not None and "n_replications" not in supplied:
                supplied["n_replications"] = len(supplied["seeds"])
            data[name] = {**preset, **supplied}
        return data

    run: Annotated[
        GroupDayTripsRunParameters,
        Field(default_factory=GroupDayTripsRunParameters),
    ]
    periods: Annotated[
        GroupDayTripsPeriodParameters,
        Field(default_factory=GroupDayTripsPeriodParameters),
    ]
    outputs: Annotated[
        GroupDayTripsOutputParameters,
        Field(default_factory=GroupDayTripsOutputParameters),
    ]
    behavior_change: Annotated[
        GroupDayTripsBehaviorChangeParameters,
        Field(default_factory=GroupDayTripsBehaviorChangeParameters),
    ]
    activity_sequences: Annotated[
        GroupDayTripsActivitySequenceParameters,
        Field(default_factory=GroupDayTripsActivitySequenceParameters),
    ]
    destination_sequences: Annotated[
        GroupDayTripsDestinationSequenceParameters,
        Field(default_factory=GroupDayTripsDestinationSequenceParameters),
    ]
    mode_sequences: Annotated[
        GroupDayTripsModeSequenceParameters,
        Field(default_factory=GroupDayTripsModeSequenceParameters),
    ]
    demand_groups: Annotated[
        GroupDayTripsDemandGroupParameters,
        Field(default_factory=GroupDayTripsDemandGroupParameters),
    ]
    plan_update: Annotated[
        GroupDayTripsPlanUpdateParameters,
        Field(default_factory=GroupDayTripsPlanUpdateParameters),
    ]
    adaptive_search: Annotated[
        GroupDayTripsAdaptiveSearchParameters,
        Field(default_factory=GroupDayTripsAdaptiveSearchParameters),
    ]

    def with_replication(self, replication: int) -> "GroupDayTripsParameters":
        """Return validated single-replication parameters for one replication."""
        data = self.model_dump(mode="python")
        data["run"] = self.run.with_replication(replication)
        return self.__class__.model_validate(data)
