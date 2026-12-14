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
from mobility.runtime.assets.context import asset_binding_context, current_bindings, current_resolver
from mobility.runtime.assets.resolver import asset_resolution_context


class PooledRunCheckpoints:
    """Checkpoint operations using the pooled runs, parameters and identity."""

    def _checkpoint_hash(self, iteration: int) -> str:
        return self._checkpoint_hashes[iteration]

    def _begin_checkpoint_stage(self, iteration: int) -> None:
        """Write a replacement cohort beside, not over, its previous state."""
        folder = self._checkpoint_manifest_path(iteration).parent / "generations"
        folder.mkdir(parents=True, exist_ok=True)
        root = pathlib.Path(tempfile.mkdtemp(prefix=f"{self._checkpoint_manifest_path(iteration).stem}_", dir=folder))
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
        generation = manifest["generation"]
        prefix = self._checkpoint_manifest_path(iteration).stem + "_"
        if (not isinstance(generation, str) or pathlib.Path(generation).name != generation
                or not generation.startswith(prefix)):
            raise ValueError("Checkpoint generation is invalid.")
        root = self._checkpoint_manifest_path(iteration).parent / "generations" / generation
        members = manifest["members"]
        if not isinstance(members, dict) or set(members) != {str(key) for key in self.runs}:
            raise ValueError("Checkpoint members do not match the cohort.")
        for key, member in members.items():
            if (not isinstance(member, dict) or not {"directory", "event_path", "event_hash"} <= member.keys()
                    or not isinstance(member.get("directory"), str)
                    or not isinstance(member.get("event_path"), (str, type(None)))
                    or not isinstance(member.get("event_hash"), (str, type(None)))
                    or ((member["event_path"] is None) != (member["event_hash"] is None))):
                raise ValueError("Checkpoint member paths are invalid.")
            if pathlib.Path(member["directory"]).resolve() != (root / key).resolve():
                raise ValueError("Checkpoint state is outside its generation.")
            if member["event_path"] is not None and pathlib.Path(member["event_path"]).resolve().parent != (root / "events").resolve():
                raise ValueError("Checkpoint events are outside their generation.")
        flows = manifest.get("mnl_flows")
        if not isinstance(flows, dict) or any(
            not isinstance(item, dict) or not isinstance(item.get("path"), str)
            or pathlib.Path(item["path"]).resolve().parent != root.resolve()
            for item in flows.values()
        ):
            raise ValueError("Checkpoint flows are outside their generation.")
        previous = {}
        replacements = {}
        for key, run in self.runs.items():
            member = members[str(key)]
            directories = run.iterations.checkpoint_directories
            state = run.iteration_state_assets[iteration - 1]
            previous[key] = (directories.get(iteration), state.transition_events_asset)
            event = state.transition_events_asset
            if state.transition_events_asset is not None and member.get("event_path"):
                event = copy(state.transition_events_asset)
                event.inputs_hash = member["event_hash"]
                event.cache_path = pathlib.Path(member["event_path"])
                event.hash_path = pathlib.Path(member["event_path"]).with_suffix(".inputs-hash")
            replacements[key] = (pathlib.Path(member["directory"]), event)
        for key, (directory, event) in replacements.items():
            run = self.runs[key]
            run.iterations.checkpoint_directories[iteration] = directory
            run.iteration_state_assets[iteration - 1].transition_events_asset = event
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
        manifests = []
        for iteration in range(1, self.parameters.run.n_steps + 1):
            try:
                manifest = json.loads(self._checkpoint_manifest_path(iteration).read_text(encoding="utf-8"))
                if (not isinstance(manifest, dict) or manifest.get("version") != 7
                        or type(manifest.get("iteration")) is not int
                        or manifest["iteration"] != iteration
                        or manifest.get("pooled_run_hash") != self._checkpoint_hash(iteration)):
                    break
                with self._using_checkpoint_locations(manifest, iteration):
                    complete = self._checkpoint_manifest_matches(iteration, manifest=manifest, needs_mnl_flows=needs_mnl_flows,
                                                                 record_diagnostics=record_diagnostics) and all(
                        not asset.is_update_needed()
                        for run in self.runs.values()
                        for asset in run.iterations.iteration(iteration).checkpoint_assets().values()
                    )
            except (OSError, ValueError, UnicodeError, KeyError, TypeError, AttributeError, IndexError):
                complete = False
            if not complete:
                break
            manifests.append(manifest)

        bindings = current_bindings.get()
        if bindings is not None:
            bindings[("checkpoint_manifests", id(self), needs_mnl_flows, record_diagnostics)] = tuple(manifests)
        return len(manifests)

    def _prepare_checkpoint_resume(self, *, needs_mnl_flows: bool = True, record_diagnostics: bool = False,
                                   resume_iteration: int | None = None) -> int:
        """Find the last consecutive completed step shared by the pooled run."""
        if not self.parameters.outputs.checkpoint_each_step:
            return 0
        self._clear_resume_checkpoint_loaders()
        with asset_binding_context():
            bindings = current_bindings.get()
            key = ("checkpoint_manifests", id(self), needs_mnl_flows, record_diagnostics)
            if resume_iteration is None or key not in bindings:
                available = self._find_checkpoint_resume(
                    needs_mnl_flows=needs_mnl_flows, record_diagnostics=record_diagnostics,
                )
                resume_iteration = available if resume_iteration is None else min(resume_iteration, available)
            manifests = bindings.get(key, ())[:resume_iteration]
        self._resume_manifests = manifests

        for run in self.runs.values():
            for state_asset in run.iteration_state_assets:
                if state_asset.iteration <= resume_iteration:
                    state_asset.resume_checkpoint_loader = run.iterations.iteration(state_asset.iteration).load_state

        for iteration, manifest in enumerate(manifests, 1):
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

    def _checkpoint_manifest_matches(self, iteration: int, manifest, *, needs_mnl_flows: bool = True,
                                     record_diagnostics: bool = False) -> bool:
        """Verify the pooled-run identity and required files before resuming."""
        return (
            isinstance(manifest, dict)
            and manifest.get("version") == 7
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
            stage = self._checkpoint_stage
            flow_folder = stage["root"]
            for run_key, flows in (mnl_flows or {}).items():
                fd, name = tempfile.mkstemp(
                    prefix=f"{manifest_path.stem}_mnl_{run_key}_",
                    suffix=".parquet", dir=flow_folder,
                )
                os.close(fd)
                path = pathlib.Path(name)
                created_files.append(path)
                flows.write_parquet(path)
                flow_files[str(run_key)] = {"path": str(path)}
            payload = json.dumps({
                "version": 7,
                "pooled_run_hash": self._checkpoint_hash(iteration),
                "iteration": iteration,
                "diagnostics": diagnostics or [],
                "mnl_flows": flow_files,
                "members": stage["members"],
                "generation": stage["root"].name,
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
        for step in self._checkpoint_hashes:
            if step >= iteration:
                self._checkpoint_manifest_path(step).unlink(missing_ok=True)

    def remove_checkpoint_manifests(self) -> None:
        """Remove this pooled run's completion markers and saved flows."""
        for step in self._checkpoint_hashes:
            manifest = self._checkpoint_manifest_path(step)
            manifest.unlink(missing_ok=True)
            for folder in (manifest.parent / "generations").glob(f"{manifest.stem}_*"):
                if folder.is_dir() and not folder.is_symlink():
                    shutil.rmtree(folder)
