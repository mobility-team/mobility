"""Persist and validate completion markers for a pooled run."""

import json
import logging
import os
import pathlib
import tempfile

from .performance_trace import trace_simulation_step
from mobility.runtime.assets.context import current_resolver
from mobility.runtime.assets.resolver import asset_resolution_context


class PooledRunCheckpoints:
    """Checkpoint operations using the pooled runs, parameters and identity."""

    def _find_checkpoint_resume(self, *, needs_mnl_flows: bool = True, record_diagnostics: bool = False) -> int:
        """Inspect the last complete cohort checkpoint without changing run state."""
        if not self.parameters.outputs.checkpoint_each_step:
            return 0
        resume_iteration = 0
        for iteration in range(1, self.parameters.run.n_steps + 1):
            try:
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
            f"{self._pooled_run_checkpoint_hash}_iteration_{iteration}.json"
        )

    def _checkpoint_manifest_matches(self, iteration: int, *, needs_mnl_flows: bool = True,
                                     record_diagnostics: bool = False) -> bool:
        """Verify the pooled-run identity and required files before resuming."""
        manifest = json.loads(self._checkpoint_manifest_path(iteration).read_text(encoding="utf-8"))
        return (
            isinstance(manifest, dict)
            and manifest.get("version") == 6
            and manifest.get("pooled_run_hash") == self._pooled_run_checkpoint_hash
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
                "pooled_run_hash": self._pooled_run_checkpoint_hash,
                "iteration": iteration,
                "diagnostics": diagnostics or [],
                "mnl_flows": flow_files,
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
        finally:
            if temporary_path is not None:
                pathlib.Path(temporary_path).unlink(missing_ok=True)
            if not published:
                for path in created_files:
                    path.unlink(missing_ok=True)

    def _invalidate_checkpoint_manifests_from(self, iteration: int) -> None:
        """Invalidate this and later pooled-run states before recomputing a step."""
        folder = self._checkpoint_manifest_path(1).parent
        prefix = f"{self._pooled_run_checkpoint_hash}_iteration_"
        for path in folder.glob(f"{prefix}*.json"):
            step = path.stem.removeprefix(prefix)
            if step.isdigit() and int(step) >= iteration:
                path.unlink(missing_ok=True)

    def remove_checkpoint_manifests(self) -> None:
        """Remove this pooled run's completion markers and saved flows."""
        manifest_folder = self._checkpoint_manifest_path(1).parent
        if manifest_folder.exists():
            for manifest_path in manifest_folder.glob(
                f"{self._pooled_run_checkpoint_hash}_iteration_*.json"
            ):
                manifest_path.unlink()
            for flow_path in manifest_folder.glob(
                f"{self._pooled_run_checkpoint_hash}_iteration_*_mnl_*.parquet"
            ):
                flow_path.unlink()
