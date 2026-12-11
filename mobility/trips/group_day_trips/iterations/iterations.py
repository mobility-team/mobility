import pathlib
import json
import os
import re
import shutil
import tempfile
from dataclasses import dataclass
from typing import Any

import polars as pl

from mobility.trips.group_day_trips.core.performance_trace import trace_simulation_step
from mobility.runtime.assets.graph import asset_graph_key
from mobility.runtime.assets.resolver import get_current_asset_resolver

from ..core.run_state import RunState
from ..plans.activity_sequences import ActivitySequences
from ..plans.activity_schedule_pool import ActivitySchedulePoolAsset
from ..plans.destination_sequences import DestinationSequences
from ..plans.mode_sequence_search import ModeSequences
from .iteration_assets import (
    CandidateCheckpointAsset,
    CurrentPlansAsset,
    CurrentPlanStepsAsset,
    PlanIdIndexAsset,
    RemainingOpportunitiesAsset,
    RngStateAsset,
    SequenceIndexAsset,
)
from ..transitions.transition_events import TransitionEventsAsset


@dataclass(frozen=True)
class IterationState:
    """Minimal persisted plan distribution required to resume a run from one iteration."""

    current_plans: pl.DataFrame
    current_plan_steps: pl.DataFrame
    candidate_plan_steps: Any
    plan_id_index: pl.DataFrame
    destination_saturation: pl.DataFrame
    rng_state: object
    destination_sequence_index: pl.DataFrame
    mode_sequence_index: pl.DataFrame
    time_sequence_steps: pl.DataFrame | None = None
    costs: pl.DataFrame | None = None


class Iteration:
    """Persisted artifacts and saved state for one PopulationGroupDayTrips iteration."""

    def __init__(self, iterations: "Iterations", iteration: int) -> None:
        self.iterations = iterations
        self.iteration = iteration

    @property
    def checkpoint_run_key(self):
        return self.iterations.checkpoint_hash_for_step(self.iteration)


    def activity_sequences(
        self,
        *,
        activity_schedule_pool: ActivitySchedulePoolAsset | None = None,
        current_plans: pl.DataFrame | None = None,
        survey_plans: pl.DataFrame | None = None,
        survey_plan_steps: pl.DataFrame | None = None,
        demand_groups: pl.DataFrame | None = None,
        parameters: Any = None,
        seed: int | None = None,
    ) -> ActivitySequences:
        """Return the activity-sequences asset for this iteration."""
        return ActivitySequences(
            is_weekday=self.iterations.is_weekday,
            iteration=self.iteration,
            activity_schedule_pool=activity_schedule_pool,
            current_plans=current_plans,
            survey_plans=survey_plans,
            survey_plan_steps=survey_plan_steps,
            demand_groups=demand_groups,
            parameters=parameters,
            seed=seed,
        )


    def mode_sequences(
        self,
        *,
        destination_sequences: DestinationSequences,
        transport_costs: Any = None,
        population_segments: list[Any] | None = None,
        parameters: Any = None,
    ) -> ModeSequences:
        """Return the mode-sequences asset for this iteration."""
        return ModeSequences(
            is_weekday=self.iterations.is_weekday,
            iteration=self.iteration,
            destination_sequences=destination_sequences,
            transport_costs=transport_costs,
            population_segments=population_segments,
            parameters=parameters,
        )


    @trace_simulation_step("checkpoint load_state")
    def load_state(self) -> IterationState:
        """Load the saved run state for this completed iteration."""
        checkpoint_assets = self.checkpoint_assets()
        missing_assets = [
            name
            for name, asset in checkpoint_assets.items()
            if asset.assets_missing()
        ]
        if missing_assets:
            raise RuntimeError(
                "Saved PopulationGroupDayTrips iteration state is incomplete. "
                f"Missing {', '.join(missing_assets)} for run_inputs_hash={self.iterations.run_inputs_hash}, "
                f"is_weekday={self.iterations.is_weekday}, iteration={self.iteration}. "
                "This cache was likely created with an older code version. "
                "Clear the saved iteration artifacts and rerun from scratch."
            )

        return IterationState(
            current_plans=checkpoint_assets["current_plans"]._get(),
            current_plan_steps=checkpoint_assets["current_plan_steps"]._get(),
            candidate_plan_steps=checkpoint_assets["candidate_plan_steps"]._get(),
            plan_id_index=checkpoint_assets["plan_id_index"]._get(),
            destination_saturation=checkpoint_assets["destination_saturation"]._get(),
            rng_state=checkpoint_assets["rng_state"]._get(),
            destination_sequence_index=checkpoint_assets[
                "destination_sequence_index"
            ]._get(),
            mode_sequence_index=checkpoint_assets["mode_sequence_index"]._get(),
            time_sequence_steps=checkpoint_assets["time_sequence_steps"]._get(),
            costs=checkpoint_assets["costs"]._get(),
        )

    def checkpoint_assets(self) -> dict[str, Any]:
        """Return the small file assets that make this iteration resumable."""
        iteration_state_folder = self.iterations.checkpoint_directory(self.iteration)
        run_key = self.checkpoint_run_key
        is_weekday = self.iterations.is_weekday
        iteration = self.iteration
        base_folder = iteration_state_folder
        return {
            "costs": SequenceIndexAsset(
                run_key=run_key, is_weekday=is_weekday, iteration=iteration,
                sequence_name="checkpoint_costs", base_folder=base_folder,
            ),
            "time_sequence_steps": SequenceIndexAsset(
                run_key=run_key, is_weekday=is_weekday, iteration=iteration,
                sequence_name="time_sequence_steps", base_folder=base_folder,
            ),
            "current_plans": CurrentPlansAsset(
                run_key=run_key,
                is_weekday=is_weekday,
                iteration=iteration,
                base_folder=base_folder,
            ),
            "current_plan_steps": CurrentPlanStepsAsset(
                run_key=run_key,
                is_weekday=is_weekday,
                iteration=iteration,
                base_folder=base_folder,
            ),
            "candidate_plan_steps": CandidateCheckpointAsset(
                run_key=run_key,
                is_weekday=is_weekday,
                iteration=iteration,
                base_folder=base_folder,
            ),
            "plan_id_index": PlanIdIndexAsset(
                run_key=run_key,
                is_weekday=is_weekday,
                iteration=iteration,
                base_folder=base_folder,
            ),
            "destination_saturation": RemainingOpportunitiesAsset(
                run_key=run_key,
                is_weekday=is_weekday,
                iteration=iteration,
                base_folder=base_folder,
            ),
            "destination_sequence_index": SequenceIndexAsset(
                run_key=run_key,
                is_weekday=is_weekday,
                iteration=iteration,
                sequence_name="destination_sequence_index",
                base_folder=base_folder,
            ),
            "mode_sequence_index": SequenceIndexAsset(
                run_key=run_key,
                is_weekday=is_weekday,
                iteration=iteration,
                sequence_name="mode_sequence_index",
                base_folder=base_folder,
            ),
            "rng_state": RngStateAsset(
                run_key=run_key,
                is_weekday=is_weekday,
                iteration=iteration,
                base_folder=base_folder,
            ),
        }


    @trace_simulation_step("checkpoint save_state")
    def save_state(self, state: RunState, rng_state: object) -> None:
        """Persist the run state for this completed iteration."""
        iteration_state_folder = self.iterations.checkpoint_directory(self.iteration)
        try:
            # A rejected checkpoint can still have individually valid cache
            # markers. Force every newly computed table to replace its old
            # contents, including when this resolver has already checked it.
            resolver = get_current_asset_resolver()
            for asset in self.checkpoint_assets().values():
                asset.hash_path.unlink(missing_ok=True)
                if resolver is not None:
                    resolver.prepared_asset_keys.discard(asset_graph_key(asset))
            CurrentPlansAsset(
                run_key=self.checkpoint_run_key,
                is_weekday=self.iterations.is_weekday,
                iteration=self.iteration,
                base_folder=iteration_state_folder,
                current_plans=state.current_plans,
            )._get()
            CurrentPlanStepsAsset(
                run_key=self.checkpoint_run_key,
                is_weekday=self.iterations.is_weekday,
                iteration=self.iteration,
                base_folder=iteration_state_folder,
                current_plan_steps=state.current_plan_steps,
            )._get()
            CandidateCheckpointAsset(
                run_key=self.checkpoint_run_key,
                is_weekday=self.iterations.is_weekday,
                iteration=self.iteration,
                base_folder=iteration_state_folder,
                candidate_plan_steps=state.candidate_plan_steps,
            )._get()
            PlanIdIndexAsset(
                run_key=self.checkpoint_run_key,
                is_weekday=self.iterations.is_weekday,
                iteration=self.iteration,
                base_folder=iteration_state_folder,
                plan_id_index=state.plan_id_index,
            )._get()
            RemainingOpportunitiesAsset(
                run_key=self.checkpoint_run_key,
                is_weekday=self.iterations.is_weekday,
                iteration=self.iteration,
                base_folder=iteration_state_folder,
                destination_saturation=state.destination_saturation,
            )._get()
            SequenceIndexAsset(
                run_key=self.checkpoint_run_key,
                is_weekday=self.iterations.is_weekday,
                iteration=self.iteration,
                sequence_name="destination_sequence_index",
                base_folder=iteration_state_folder,
                sequence_index=state.destination_sequence_index,
            )._get()
            SequenceIndexAsset(
                run_key=self.checkpoint_run_key,
                is_weekday=self.iterations.is_weekday,
                iteration=self.iteration,
                sequence_name="mode_sequence_index",
                base_folder=iteration_state_folder,
                sequence_index=state.mode_sequence_index,
            )._get()
            RngStateAsset(
                run_key=self.checkpoint_run_key,
                is_weekday=self.iterations.is_weekday,
                iteration=self.iteration,
                base_folder=iteration_state_folder,
                rng_state=rng_state,
            )._get()
            SequenceIndexAsset(
                run_key=self.checkpoint_run_key,
                is_weekday=self.iterations.is_weekday,
                iteration=self.iteration,
                sequence_name="time_sequence_steps",
                base_folder=iteration_state_folder,
                sequence_index=state.schedule_steps,
            )._get()
            SequenceIndexAsset(
                run_key=self.checkpoint_run_key,
                is_weekday=self.iterations.is_weekday,
                iteration=self.iteration,
                sequence_name="checkpoint_costs",
                base_folder=iteration_state_folder,
                sequence_index=state.costs,
            )._get()
        except Exception as exc:
            raise RuntimeError(
                "Failed to save PopulationGroupDayTrips iteration state for "
                f"run_inputs_hash={self.iterations.run_inputs_hash}, "
                f"is_weekday={self.iterations.is_weekday}, iteration={self.iteration}. "
                "Call `remove()` to clear cached iteration artifacts and rerun from scratch."
            ) from exc


    def cache_transition_events(self, transition_events: pl.LazyFrame) -> None:
        """Cache transition events produced during this iteration."""
        TransitionEventsAsset(
            run_key=self.checkpoint_run_key,
            is_weekday=self.iterations.is_weekday,
            iteration=self.iteration,
            base_folder=self.iterations.folder_paths["transitions"],
            transition_events=transition_events,
        )._get()


class Iterations:
    """Persisted iteration collection for one PopulationGroupDayTrips run."""

    def __init__(
        self,
        *,
        run_inputs_hash: str,
        is_weekday: bool,
        base_folder: pathlib.Path,
    ) -> None:
        self.run_inputs_hash = run_inputs_hash
        self.checkpoint_hashes = {}
        self.checkpoint_directories = {}
        self.is_weekday = is_weekday
        self.base_folder = pathlib.Path(base_folder)
        self.folder_paths = self._build_folder_paths()


    def prepare(self, *, resume: bool = False) -> None:
        """Create run-scoped iteration folders, optionally clearing old contents first."""
        def ensure_dir(path: pathlib.Path) -> pathlib.Path:
            if resume is False:
                shutil.rmtree(path, ignore_errors=True)
            path.mkdir(parents=True, exist_ok=True)
            return path

        self.folder_paths = {name: ensure_dir(path) for name, path in self.folder_paths.items()}


    def has_complete_checkpoints(self, n_steps: int) -> bool:
        """Check that every requested checkpoint file and identity is valid."""
        try:
            return all(
                not asset.is_update_needed()
                for iteration in range(1, n_steps + 1)
                for asset in self.iteration(iteration).checkpoint_assets().values()
            )
        except (OSError, UnicodeError, ValueError):
            return False


    def iteration(self, iteration: int) -> Iteration:
        """Return the persisted object for one iteration."""
        return Iteration(self, iteration)

    def checkpoint_hash_for_step(self, iteration: int) -> str:
        return self.checkpoint_hashes.get(iteration, self.run_inputs_hash)

    def checkpoint_directory(self, iteration: int) -> pathlib.Path:
        return self.checkpoint_directories.get(iteration, self.folder_paths["iteration-state"])

    def diagnostic_path(self, iteration: int) -> pathlib.Path:
        key = self.checkpoint_hash_for_step(iteration)
        folder = (self.checkpoint_directories[iteration] / "diagnostics"
                  if iteration in self.checkpoint_directories else self.base_folder / "iteration-diagnostics")
        return folder / f"{key}_{int(self.is_weekday)}_{iteration}.json"

    def read_diagnostic(self, iteration: int) -> dict | None:
        path = self.diagnostic_path(iteration)
        try:
            row = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError, UnicodeError):
            return None
        from ..evaluation.iteration_metrics import IterationMetricsHistory
        if (not isinstance(row, dict) or type(row.get("step")) is not int or row["step"] != iteration
                or any(type(row.get(name)) not in (int, float)
                       for name in IterationMetricsHistory.schema() if name != "step")):
            return None
        return row

    def write_diagnostic(self, iteration: int, row: dict) -> None:
        path = self.diagnostic_path(iteration)
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as output:
                json.dump(row, output)
            os.replace(temporary, path)
        finally:
            pathlib.Path(temporary).unlink(missing_ok=True)


    def discard_future_iterations(self, *, iteration: int) -> None:
        """Delete per-iteration artifacts strictly after the given iteration."""
        artifact_patterns = {
            "transitions": ["*transition_events_*.parquet"],
            "iteration-state": [
                "*current_plans_*.parquet",
                "*current_plan_steps_*.parquet",
                "*candidate_checkpoint_*.parquet",
                "*candidate_checkpoint_*.json",
                "*plan_id_index_*.parquet",
                "*destination_sequence_index_*.parquet",
                "*mode_sequence_index_*.parquet",
                "*time_sequence_steps_*.parquet",
                "*checkpoint_costs_*.parquet",
                "*remaining_opportunities_*.parquet",
                "*rng_state_*.pkl",
                "*iteration_complete_*.json",
            ],
        }
        for folder_name, patterns in artifact_patterns.items():
            for pattern in patterns:
                self._discard_files_after_iteration(
                    self.folder_paths[folder_name],
                    pattern,
                    iteration,
                )


    def list_transition_event_paths(self) -> list[pathlib.Path]:
        """Return persisted transition-event files in iteration order."""
        paths = list(self.folder_paths["transitions"].glob("*transition_events_*.parquet"))
        return sorted(paths, key=self._get_iteration_from_path)


    def remove_all(self) -> None:
        """Remove all shared iteration cache folders.

        This is a low-level cache maintenance helper. Normal Run.remove() does
        not call it because unchanged iteration assets can be reused by other
        scenario runs.
        """
        for path in self.folder_paths.values():
            shutil.rmtree(path, ignore_errors=True)
        shutil.rmtree(self.base_folder / "iteration-diagnostics", ignore_errors=True)


    def _build_folder_paths(self) -> dict[str, pathlib.Path]:
        """Return stable folders used for content-addressed iteration artifacts."""
        folder_names = [
            "transitions",
            "iteration-state",
        ]
        return {name: self.base_folder / name for name in folder_names}


    def _discard_files_after_iteration(
        self,
        folder: pathlib.Path,
        pattern: str,
        keep_up_to_iteration: int,
    ) -> None:
        """Delete files matching one iteration pattern beyond the keep boundary."""
        for path in folder.glob(pattern):
            file_iteration = self._get_iteration_from_path(path)
            if file_iteration > keep_up_to_iteration:
                path.unlink(missing_ok=True)


    def _get_iteration_from_path(self, path: pathlib.Path) -> int:
        """Extract the iteration number from one artifact filename."""
        match = re.search(r"(\d+)(?=\.[^.]+$)", path.name)
        if match is None:
            raise ValueError(f"Could not infer iteration from artifact path: {path}")
        return int(match.group(1))
