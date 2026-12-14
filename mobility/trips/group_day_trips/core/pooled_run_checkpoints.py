"""Persist and validate completion markers for a pooled run."""

import json
import logging
import os
import pathlib
import shutil
import tempfile
from contextlib import contextmanager
from copy import copy

from .performance_trace import trace_simulation_step
from mobility.runtime.assets.context import current_resolver
from mobility.runtime.assets.resolver import asset_resolution_context


class PooledRunCheckpoints:
    """Checkpoint operations using the pooled runs, parameters and identity."""

    def _checkpoint_hash(self, iteration: int) -> str:
        return getattr(self, "_checkpoint_hashes", {}).get(iteration, self._pooled_run_checkpoint_hash)

    def _begin_checkpoint_stage(self, iteration: int) -> None:
        """Write a replacement cohort beside, not over, its previous state."""
        if not all(hasattr(run.iterations, "checkpoint_directories") for run in self.runs.values()):
            return
        folder = self._checkpoint_manifest_path(iteration).parent / "generations"
        folder.mkdir(parents=True, exist_ok=True)
        root = pathlib.Path(tempfile.mkdtemp(prefix="checkpoint-", dir=folder))
        previous = {}
        members = {}
        self._checkpoint_stage = {"iteration": iteration, "root": root,
                                  "previous": previous, "members": members}
        try:
            for key, run in self.runs.items():
                directories = run.iterations.checkpoint_directories
                state = run.iteration_state_assets[iteration - 1]
                old_event = state.transition_events_asset
                previous[key] = (directories.get(iteration), old_event)
                directory = root / str(key)
                directories[iteration] = directory
                event_path = None
                if old_event is not None:
                    event = copy(old_event)
                    event.cache_path = root / "events" / old_event.cache_path.name
                    event.hash_path = event.cache_path.with_suffix(".inputs-hash")
                    event.cache_path.parent.mkdir(parents=True, exist_ok=True)
                    state.transition_events_asset = event
                    event_path = str(event.cache_path)
                members[str(key)] = {"directory": str(directory), "event_path": event_path,
                                     "event_hash": old_event.inputs_hash if old_event is not None else None}
        except BaseException:
            self._abort_checkpoint_stage()
            raise

    def _abort_checkpoint_stage(self) -> None:
        stage = getattr(self, "_checkpoint_stage", None)
        if stage is None:
            return
        iteration = stage["iteration"]
        for key, (directory, event) in stage["previous"].items():
            run = self.runs[key]
            if directory is None:
                run.iterations.checkpoint_directories.pop(iteration, None)
            else:
                run.iterations.checkpoint_directories[iteration] = directory
            run.iteration_state_assets[iteration - 1].transition_events_asset = event
        shutil.rmtree(stage["root"], ignore_errors=True)
        self._checkpoint_stage = None

    def _apply_checkpoint_locations(self, manifest, iteration):
        previous = {}
        for key, run in self.runs.items():
            member = manifest.get("members", {}).get(str(key))
            if member is None or not hasattr(run.iterations, "checkpoint_directories"):
                continue
            directories = run.iterations.checkpoint_directories
            state = run.iteration_state_assets[iteration - 1]
            previous[key] = (directories.get(iteration), state.transition_events_asset)
            directories[iteration] = pathlib.Path(member["directory"])
            if state.transition_events_asset is not None and member.get("event_path"):
                event = copy(state.transition_events_asset)
                event.inputs_hash = member.get("event_hash", event.inputs_hash)
                event.cache_path = pathlib.Path(member["event_path"])
                event.hash_path = pathlib.Path(member["event_path"]).with_suffix(".inputs-hash")
                state.transition_events_asset = event
        return previous

    @contextmanager
    def _using_checkpoint_locations(self, manifest, iteration):
        previous = self._apply_checkpoint_locations(manifest, iteration)
        try:
            yield
        finally:
            for key, (directory, event) in previous.items():
                run = self.runs[key]
                if directory is None:
                    run.iterations.checkpoint_directories.pop(iteration, None)
                else:
                    run.iterations.checkpoint_directories[iteration] = directory
                run.iteration_state_assets[iteration - 1].transition_events_asset = event

    def _find_checkpoint_resume(self, *, needs_mnl_flows: bool = True, record_diagnostics: bool = False) -> int:
        """Inspect the last complete cohort checkpoint without changing run state."""
        if not self.parameters.outputs.checkpoint_each_step:
            return 0
        resume_iteration = 0
        for iteration in range(1, self.parameters.run.n_steps + 1):
            try:
                manifest = json.loads(self._checkpoint_manifest_path(iteration).read_text(encoding="utf-8"))
                with self._using_checkpoint_locations(manifest, iteration):
                    complete = self._checkpoint_manifest_matches(iteration, needs_mnl_flows=needs_mnl_flows,
                                                                 record_diagnostics=record_diagnostics) and all(
                        not asset.is_update_needed()
                        for run in self.runs.values()
                        for asset in run.iterations.iteration(iteration).checkpoint_assets().values()
                    )
            except (OSError, ValueError, UnicodeError, KeyError, TypeError, AttributeError):
                complete = False
            if not complete:
                break
            resume_iteration = iteration

        return resume_iteration

    def _prepare_checkpoint_resume(self, *, needs_mnl_flows: bool = True, record_diagnostics: bool = False,
                                   resume_iteration: int | None = None) -> int:
        """Find the last consecutive completed step shared by the pooled run."""
        if not self.parameters.outputs.checkpoint_each_step:
            return 0
        self._clear_resume_checkpoint_loaders()
        if resume_iteration is None:
            resume_iteration = self._find_checkpoint_resume(
                needs_mnl_flows=needs_mnl_flows, record_diagnostics=record_diagnostics,
            )

        for run in self.runs.values():
            for state_asset in run.iteration_state_assets:
                if state_asset.iteration <= resume_iteration:
                    state_asset.resume_checkpoint_loader = run.iterations.iteration(state_asset.iteration).load_state

        for iteration in range(1, resume_iteration + 1):
            manifest = json.loads(self._checkpoint_manifest_path(iteration).read_text(encoding="utf-8"))
            self._apply_checkpoint_locations(manifest, iteration)

        if resume_iteration:
            logging.info("Resuming the coordinated pooled run from step %s.", resume_iteration)
        return resume_iteration

    def _clear_resume_checkpoint_loaders(self) -> None:
        """Prevent one scenario from resuming without its other pooled runs."""
        for run in self.runs.values():
            for state_asset in run.iteration_state_assets:
                state_asset.resume_checkpoint_loader = None

    def _checkpoint_manifest_path(self, iteration: int) -> pathlib.Path:
        """Return the pooled-run marker written after all scenario states are saved."""
        checkpoint_folder = (
            next(iter(self.runs.values())).iterations.base_folder
            / "pooled-run-checkpoints"
        )
        return checkpoint_folder / (
            f"{self._checkpoint_hash(iteration)}_iteration_{iteration}.json"
        )

    def _checkpoint_manifest_matches(self, iteration: int, *, needs_mnl_flows: bool = True,
                                     record_diagnostics: bool = False) -> bool:
        """Verify the pooled-run identity and required files before resuming."""
        manifest = json.loads(self._checkpoint_manifest_path(iteration).read_text(encoding="utf-8"))
        return (
            isinstance(manifest, dict)
            and manifest.get("version") == 6
            and manifest.get("pooled_run_hash") == self._checkpoint_hash(iteration)
            and type(manifest.get("iteration")) is int
            and manifest.get("iteration") == iteration
            and isinstance(manifest.get("diagnostics"), list)
            and (not record_diagnostics or all(
                run.iterations.read_diagnostic(iteration) is not None for run in self.runs.values()))
            and (not self.parameters.outputs.cache_step_events or all(
                not run.iteration_state_assets[iteration - 1].transition_events_asset.is_update_needed()
                for run in self.runs.values()
            ))
            and (not needs_mnl_flows or iteration != self.parameters.run.n_steps or
                 set(manifest.get("mnl_flows", {})) == {str(key) for key in self.runs})
            and (not needs_mnl_flows or iteration != self.parameters.run.n_steps or all(
                pathlib.Path(item["path"]).is_file()
                for item in manifest.get("mnl_flows", {}).values()
            ))
        )

    @trace_simulation_step("checkpoint manifest")
    def _write_checkpoint_manifest(self, iteration: int, diagnostics=None, mnl_flows=None) -> None:
        """Mark an outer iteration resumable only after every scenario completes."""
        if not self.parameters.outputs.checkpoint_each_step:
            return
        manifest_path = self._checkpoint_manifest_path(iteration)
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        flow_files = {}
        created_files = []
        temporary_path = None
        published = False
        try:
            # A previous manifest may still be read by another execution.
            # Give new flow files unique names until the manifest is replaced.
            for run_key, flows in (mnl_flows or {}).items():
                fd, name = tempfile.mkstemp(
                    prefix=f"{manifest_path.stem}_mnl_{run_key}_",
                    suffix=".parquet", dir=manifest_path.parent,
                )
                os.close(fd)
                path = pathlib.Path(name)
                created_files.append(path)
                flows.write_parquet(path)
                flow_files[str(run_key)] = {"path": str(path)}
            payload = json.dumps({
                "version": 6,
                "pooled_run_hash": self._checkpoint_hash(iteration),
                "iteration": iteration,
                "diagnostics": diagnostics or [],
                "mnl_flows": flow_files,
                **({"members": self._checkpoint_stage["members"]}
                   if getattr(self, "_checkpoint_stage", None) is not None else {}),
            })
            fd, temporary_path = tempfile.mkstemp(
                prefix=f".{manifest_path.name}.", suffix=".tmp", dir=manifest_path.parent
            )
            with os.fdopen(fd, "w", encoding="utf-8") as file:
                file.write(payload)
            with asset_resolution_context(current_resolver.get()) as resolver:
                resolver.validate_dependencies(self)
            os.replace(temporary_path, manifest_path)
            published = True
            if getattr(self, "_checkpoint_stage", None) is not None:
                self._checkpoint_stage = None
                self._invalidate_checkpoint_manifests_from(iteration + 1)
        finally:
            if temporary_path is not None:
                pathlib.Path(temporary_path).unlink(missing_ok=True)
            if not published:
                for path in created_files:
                    path.unlink(missing_ok=True)

    def _invalidate_checkpoint_manifests_from(self, iteration: int) -> None:
        """Invalidate this and later pooled-run states before recomputing a step."""
        folder = self._checkpoint_manifest_path(1).parent
        if getattr(self, "_checkpoint_hashes", None):
            for step in self._checkpoint_hashes:
                if step >= iteration:
                    self._checkpoint_manifest_path(step).unlink(missing_ok=True)
            return
        prefix = f"{self._pooled_run_checkpoint_hash}_iteration_"
        for path in folder.glob(f"{prefix}*.json"):
            step = path.stem.removeprefix(prefix)
            if step.isdigit() and int(step) >= iteration:
                path.unlink(missing_ok=True)

    def remove_checkpoint_manifests(self) -> None:
        """Remove this pooled run's completion markers and saved flows."""
        manifest_folder = self._checkpoint_manifest_path(1).parent
        if manifest_folder.exists():
            if getattr(self, "_checkpoint_hashes", None):
                for step in self._checkpoint_hashes:
                    manifest = self._checkpoint_manifest_path(step)
                    manifest.unlink(missing_ok=True)
                    for flow_path in manifest_folder.glob(f"{manifest.stem}_mnl_*.parquet"):
                        flow_path.unlink()
                return
            for manifest_path in manifest_folder.glob(
                f"{self._pooled_run_checkpoint_hash}_iteration_*.json"
            ):
                manifest_path.unlink()
            for flow_path in manifest_folder.glob(
                f"{self._pooled_run_checkpoint_hash}_iteration_*_mnl_*.parquet"
            ):
                flow_path.unlink()
