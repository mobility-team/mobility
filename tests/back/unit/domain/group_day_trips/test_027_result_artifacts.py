"""Tests for transactional result exports."""

from pathlib import Path

import pytest

from mobility.trips.group_day_trips.results import artifacts
from mobility.trips.group_day_trips.results.artifacts import ArtifactExport, publish_artifacts


def test_export_rejects_directory_even_when_overwriting(tmp_path):
    destination = tmp_path / "existing"
    destination.mkdir()
    (destination / "important.txt").write_text("keep")

    with pytest.raises(IsADirectoryError):
        publish_artifacts(ArtifactExport(destination, lambda path: path.write_text("new"), overwrite=True))
    assert (destination / "important.txt").read_text() == "keep"


def test_export_destination_named_previous_does_not_collide_with_backup(tmp_path):
    destination = tmp_path / "previous"
    destination.write_text("old")
    publish_artifacts(ArtifactExport(destination, lambda path: path.write_text("new"), overwrite=True))
    assert destination.read_text() == "new"


def test_export_rejects_equivalent_destination_paths(tmp_path):
    (tmp_path / "sub").mkdir()
    destination = tmp_path / "result.txt"
    exports = [ArtifactExport(destination, lambda path: path.write_text("first"), overwrite=True),
               ArtifactExport(tmp_path / "sub" / ".." / "result.txt", lambda path: path.write_text("second"), overwrite=True)]
    with pytest.raises(ValueError, match="unique"):
        publish_artifacts(exports)
    assert not destination.exists()


def test_export_replaces_symlink_entry_without_modifying_target(tmp_path):
    target, link = tmp_path / "target.txt", tmp_path / "link.txt"
    target.write_text("original")
    try:
        link.symlink_to(target)
    except OSError:
        pytest.skip("Symlink creation is unavailable")
    publish_artifacts(ArtifactExport(link, lambda path: path.write_text("new"), overwrite=True))
    assert target.read_text() == "original"
    assert not link.is_symlink() and link.read_text() == "new"


def test_export_rejects_dangling_symlink_without_overwrite(tmp_path):
    target, link = tmp_path / "missing.txt", tmp_path / "link.txt"
    try:
        link.symlink_to(target)
    except OSError:
        pytest.skip("Symlink creation is unavailable")
    with pytest.raises(FileExistsError):
        publish_artifacts(ArtifactExport(link, lambda path: path.write_text("new")))
    assert link.is_symlink() and not target.exists()


def test_cached_waterfall_is_invalid_when_captured_events_are_missing(monkeypatch):
    from types import SimpleNamespace
    from mobility.trips.group_day_trips.results.assets.metric import Metric
    from mobility.trips.group_day_trips.results.waterfall import _WaterfallMetric

    present = {"value": True}
    event = SimpleNamespace(is_update_needed=lambda: not present["value"])
    run = SimpleNamespace(iteration_state_assets=[SimpleNamespace(transition_events_asset=event)])
    metric = object.__new__(_WaterfallMetric)
    metric.results = SimpleNamespace(run_contexts=[SimpleNamespace(run=run)])
    monkeypatch.setattr(Metric, "is_update_needed", lambda self: False)
    assert not metric.is_update_needed()
    present["value"] = False
    assert metric.is_update_needed()


def test_waterfall_reports_missing_checkpoint_events_before_resume(tmp_path):
    from contextlib import nullcontext
    import json
    from types import SimpleNamespace
    from mobility.trips.group_day_trips.results.waterfall import _WaterfallMetric

    manifest = tmp_path / "checkpoint.json"
    manifest.write_text(json.dumps({"version": 6, "pooled_run_hash": "run"}))
    coordinator = SimpleNamespace(_checkpoint_manifest_path=lambda step: manifest,
                                  _checkpoint_hash=lambda step: "run",
                                  _using_checkpoint_locations=lambda manifest, step: nullcontext())
    state = SimpleNamespace(transition_events_asset=SimpleNamespace(is_update_needed=lambda: True))
    run = SimpleNamespace(pooled_run=coordinator, iteration_state_assets=[state],
                          parameters=SimpleNamespace(outputs=SimpleNamespace(checkpoint_each_step=True)))
    metric = object.__new__(_WaterfallMetric)
    metric.results = SimpleNamespace(run_contexts=[SimpleNamespace(run=run)])
    metric.inputs = {"dependencies": ()}
    with pytest.raises(ValueError, match=r"steps \[1\].*Clear the saved checkpoints"):
        metric.validate_resume_history()
    from mobility.trips.group_day_trips.results.simulation_runner import SimulationRunner
    runner = object.__new__(SimulationRunner)
    runner.requests = [metric]
    runner.resolver = None
    with pytest.raises(ValueError, match=r"steps \[1\].*Clear the saved checkpoints"):
        runner.execute()
    manifest.write_text("[]")
    metric.validate_resume_history()


def test_exports_are_published_after_every_artifact_is_staged(tmp_path):
    first = tmp_path / "first.txt"
    second = tmp_path / "second.txt"
    first.write_text("old")

    def write_first(path):
        path.write_text("new")

    def fail_second(path):
        assert first.read_text() == "old"
        raise ValueError("could not render")

    with pytest.raises(ValueError, match="could not render"):
        publish_artifacts({
            "first": ArtifactExport(first, write_first, overwrite=True),
            "second": ArtifactExport(second, fail_second),
        })
    assert first.read_text() == "old"
    assert not second.exists()
    assert list(tmp_path.iterdir()) == [first]


def test_export_publish_failure_restores_replaced_files(tmp_path, monkeypatch):
    first = tmp_path / "first.txt"
    second = tmp_path / "second.txt"
    first.write_text("old")
    real_link = artifacts.os.link

    def fail_second_link(source, destination):
        if Path(destination) == second:
            raise OSError("publish failed")
        return real_link(source, destination)

    monkeypatch.setattr(artifacts.os, "link", fail_second_link)
    with pytest.raises(OSError, match="publish failed"):
        publish_artifacts({
            "first": ArtifactExport(first, lambda path: path.write_text("new"), overwrite=True),
            "second": ArtifactExport(second, lambda path: path.write_text("other")),
        })
    assert first.read_text() == "old"
    assert not second.exists()
    assert list(tmp_path.iterdir()) == [first]


def test_failed_export_rollback_preserves_the_original_backup(tmp_path, monkeypatch):
    first, second = tmp_path / "first.txt", tmp_path / "second.txt"
    first.write_text("original")
    real_replace = artifacts.os.replace

    def fail_restore(source, destination):
        if Path(source).name == "previous":
            raise OSError("restore failed")
        return real_replace(source, destination)

    def fail_publish(source, destination):
        raise OSError("publish failed")

    monkeypatch.setattr(artifacts.os, "replace", fail_restore)
    monkeypatch.setattr(artifacts.os, "link", fail_publish)
    with pytest.raises(RuntimeError, match="backup retained at") as error:
        publish_artifacts({
            "first": ArtifactExport(first, lambda path: path.write_text("replacement"), overwrite=True),
            "second": ArtifactExport(second, lambda path: path.write_text("other")),
        })
    backups = list(tmp_path.glob(".mobility-export-*/previous"))
    assert len(backups) == 1 and backups[0].read_text() == "original"
    assert str(backups[0]) in str(error.value)
    assert not second.exists()


def test_export_never_removes_a_competing_file(tmp_path, monkeypatch):
    destination = tmp_path / "result.txt"

    def competing_link(source, path):
        Path(path).write_text("another writer")
        raise FileExistsError(path)

    monkeypatch.setattr(artifacts.os, "link", competing_link)
    with pytest.raises(FileExistsError):
        publish_artifacts({"result": ArtifactExport(destination, lambda path: path.write_text("ours"))})
    assert destination.read_text() == "another writer"


@pytest.mark.parametrize("evaluator_name", ["car", "transit"])
def test_network_evaluators_resolve_graph_before_reading_sidecars(tmp_path, evaluator_name):
    from types import SimpleNamespace

    import polars as pl
    from mobility.trips.group_day_trips.evaluation.graph_lines import graph_lines
    from mobility.trips.group_day_trips.evaluation.public_transport_network_evaluation import PublicTransportNetworkEvaluation

    class Graph:
        cache_path = tmp_path / "graphs" / "g-graph.parquet"
        resolved = 0

        def get(self):
            self.resolved += 1
            self.cache_path.parent.mkdir(parents=True, exist_ok=True)
            pl.DataFrame({"from": ["a", "a"], "to": ["b", "c"], "dist": [3.0, 5.0]}).write_parquet(self.cache_path.parent / "gdata.parquet")
            pl.DataFrame({"id": ["a", "b", "c"], "ref": ["1", "2", "3"]}).write_parquet(self.cache_path.parent / "gdict.parquet")
            pl.DataFrame({"vertex_id": ["1", "2"], "x": [0.0, 1.0], "y": [0.0, 1.0]}).write_parquet(tmp_path / "g-vertices.parquet")
        _get = get

    graph = Graph()
    lines = graph_lines(graph, public_transport=evaluator_name == "transit")
    assert graph.resolved == 1
    assert lines["time"].to_list() == ([3.0, 3.0] if evaluator_name == "transit" else [3.0, 3.0, 5.0])
    if evaluator_name == "transit":
        mode = SimpleNamespace(inputs={"parameters": SimpleNamespace(name="walk/public_transport/walk"),
                                       "travel_costs": SimpleNamespace(intermodal_graph=SimpleNamespace(public_transport_graph=graph))})
        geometry = PublicTransportNetworkEvaluation(SimpleNamespace(modes=[mode])).calculate()
        assert geometry["time"].tolist() == [3.0]
        assert list(geometry.geometry.iloc[0].coords) == [(0.0, 0.0), (1.0, 1.0)]
    else:
        from mobility.trips.group_day_trips.evaluation.car_traffic_evaluation import CarTrafficEvaluation

        costs = SimpleNamespace(modified_path_graph=graph, inputs={"congested_path_graph": graph})
        mode = SimpleNamespace(inputs={"parameters": SimpleNamespace(name="car"), "travel_costs": costs})
        flow = SimpleNamespace(get=lambda: None, _get=lambda: None)
        run = SimpleNamespace(iteration_transport_cost_assets=[SimpleNamespace(congestion_flows=flow, modes=[mode])])
        geometry = CarTrafficEvaluation(SimpleNamespace(modes=[mode], run=run)).calculate(1)
        assert geometry["edge_id"].tolist() == [0]
        assert geometry["time_ratio"].tolist() == [1.0]
        assert list(geometry.geometry.iloc[0].coords) == [(0.0, 0.0), (1.0, 1.0)]


def test_car_traffic_uses_selected_step_congestion_and_preserves_edge_ids(monkeypatch):
    from types import SimpleNamespace

    import polars as pl
    from mobility.trips.group_day_trips.evaluation import car_traffic_evaluation

    free_graph, congested_graph, road_flows = object(), object(), object()
    selected = []

    def graph_lines(graph):
        time = [2.0, 2.0, 5.0, 5.0] if graph is free_graph else [4.0, 4.0, 15.0, 15.0]
        return pl.DataFrame({"edge_id": [5, 5, 9, 9], "point_id": [0, 1, 0, 1],
                             "x": [0.0, 1.0, 2.0, 3.0], "y": [0.0] * 4, "time": time})

    def asset_for_road_flows(value):
        selected.append(value)
        return SimpleNamespace(inputs={"congested_path_graph": congested_graph})

    monkeypatch.setattr(car_traffic_evaluation, "graph_lines", graph_lines)
    costs = SimpleNamespace(modified_path_graph=free_graph, asset_for_road_flows=asset_for_road_flows)
    mode = SimpleNamespace(inputs={"parameters": SimpleNamespace(name="car"), "travel_costs": costs})
    runs = [SimpleNamespace(congestion_flows=SimpleNamespace(get=lambda: None, _get=lambda: None), modes=[]),
            SimpleNamespace(congestion_flows=SimpleNamespace(get=lambda: road_flows, _get=lambda: road_flows), modes=[mode])]
    result = car_traffic_evaluation.CarTrafficEvaluation(
        SimpleNamespace(modes=[], run=SimpleNamespace(iteration_transport_cost_assets=runs))
    ).calculate(2)
    assert selected == [road_flows]
    assert result["edge_id"].tolist() == [5, 9]
    assert result["time_ratio"].tolist() == [2.0, 3.0]
    assert [list(line.coords) for line in result.geometry] == [
        [(0.0, 0.0), (1.0, 0.0)], [(2.0, 0.0), (3.0, 0.0)],
    ]
    runs[1].congestion_flows.get = lambda: pytest.fail("Captured flows should be reused")
    captured = car_traffic_evaluation.CarTrafficEvaluation(
        SimpleNamespace(road_flow_asset=road_flows, run=SimpleNamespace(iteration_transport_cost_assets=runs))
    ).calculate(2)
    assert captured["time_ratio"].tolist() == [2.0, 3.0]


def test_concurrent_routes_use_isolated_scratch_and_retry_after_failure(tmp_path, monkeypatch):
    import json
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from types import SimpleNamespace

    import polars as pl
    from mobility.trips.group_day_trips.evaluation import routing_evaluation

    barrier = threading.Barrier(2)
    outputs = []

    class Script:
        def __init__(self, path):
            pass

        def run(self, args):
            output = Path(args[-1])
            outputs.append(output)
            value = json.loads(args[1])[0]
            if value == 99:
                raise RuntimeError("routing failed")
            pl.DataFrame({"value": [value]}).write_parquet(output)
            if value in (1, 2):
                barrier.wait(timeout=10)

    monkeypatch.setattr(routing_evaluation, "RScriptRunner", Script)
    evaluator = routing_evaluation.RoutingEvaluation(None)
    graph = SimpleNamespace(cache_path=tmp_path / "graph")

    def request(value):
        routes = pl.DataFrame({"vertex_id": [value], "vertex_id_to": [10]})
        return evaluator.run_cpprouting_get_path_pair(routes, graph)["value"][0]

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(request, [1, 2])) == [1, 2]
    with pytest.raises(RuntimeError, match="routing failed"):
        request(99)
    assert request(3) == 3
    assert len({path.parent for path in outputs}) == 4
    assert all(not path.parent.exists() for path in outputs)


def test_routing_resolves_graph_and_zones_before_reading_them(monkeypatch, tmp_path):
    from types import SimpleNamespace

    from mobility.trips.group_day_trips.evaluation.routing_evaluation import RoutingEvaluation

    resolved = []
    graph = SimpleNamespace(cache_path=tmp_path / "graph", get=lambda: resolved.append("graph"), _get=lambda: resolved.append("graph"))
    zones = SimpleNamespace(get=lambda: resolved.append("zones"), _get=lambda: resolved.append("zones"))
    evaluator = RoutingEvaluation(SimpleNamespace(modes=[], transport_zones=zones))
    monkeypatch.setattr(evaluator, "get_mode_graph", lambda *args: graph)

    def graph_location(asset):
        assert resolved == ["graph", "zones"]
        return tmp_path, "graph"

    monkeypatch.setattr(evaluator, "get_graph_folder_and_hash", graph_location)
    monkeypatch.setattr(evaluator, "get_vertices", lambda *args: "vertices")
    monkeypatch.setattr(evaluator, "convert_to_dataframe", lambda routes: routes)
    monkeypatch.setattr(evaluator, "join_transport_zone_info", lambda routes, zones: routes)
    monkeypatch.setattr(evaluator, "snap_routes_to_graph", lambda routes, *args: routes)
    monkeypatch.setattr(evaluator, "run_cpprouting_get_path_pair", lambda *args: "paths")
    monkeypatch.setattr(evaluator, "get_graph_data", lambda *args: ("data", "lookup"))
    monkeypatch.setattr(evaluator, "create_geopandas_paths", lambda *args: "geometry")
    assert evaluator.calculate([]) == "geometry"


@pytest.mark.parametrize("crs", ["EPSG:3035", "EPSG:4326"])
def test_reference_and_route_coordinates_match_zones_in_either_crs(crs):
    from types import SimpleNamespace

    import geopandas as gpd
    from mobility.trips.group_day_trips.evaluation.routing_evaluation import RoutingEvaluation
    from mobility.trips.group_day_trips.evaluation.travel_costs_evaluation import TravelCostsEvaluation

    points = gpd.GeoSeries(gpd.points_from_xy([2.35, 2.45], [48.85, 48.85]), crs="EPSG:4326").to_crs("EPSG:3035")
    zones = gpd.GeoDataFrame(
        {"transport_zone_id": ["a", "b"], "x": points.x, "y": points.y},
        geometry=points.buffer(500), crs="EPSG:3035",
    ).to_crs(crs)
    route = {"origin": {"name": "A", "lon": 2.35, "lat": 48.85},
             "destination": {"name": "B", "lon": 2.45, "lat": 48.85}}
    cost = {**route, "source": "survey", "departure_hour": 8,
            "travel_costs": [{"mode": "car", "time": 1.0, "distance": 10.0}]}
    cost_evaluator = TravelCostsEvaluation()
    cost_rows = cost_evaluator.join_transport_zone_ids(cost_evaluator.convert_to_dataframe([cost]), zones)
    routing = RoutingEvaluation(None)
    route_rows = routing.join_transport_zone_info(
        routing.convert_to_dataframe([route]), SimpleNamespace(get=lambda: zones, _get=lambda: zones),
    )
    assert cost_rows.select("from", "to").rows() == [("a", "b")]
    assert route_rows.select("from", "to").rows() == [("a", "b")]


def test_animation_encodes_selected_frames_without_writing_files(monkeypatch):
    import io
    from types import SimpleNamespace

    import polars as pl
    from PIL import Image
    from mobility.trips.group_day_trips.results import animation

    titles = []

    class Figure:
        def to_image(self, **kwargs):
            image = Image.new("RGB", (2, 2), (len(titles) * 50, 0, 0))
            data = io.BytesIO()
            image.save(data, format="PNG")
            return data.getvalue()

    class Maps:
        def __init__(self, *args, **kwargs):
            pass

        def metric(self, frame, **kwargs):
            titles.append(kwargs["frame_title"])
            return Figure()

    monkeypatch.setattr(animation, "TransportZoneMaps", Maps)
    values = pl.DataFrame({"step": [1, 2], "home_zone_id": ["a", "a"],
                           "gap": [0.1, 0.2], "global_gap": [0.05, 0.1]})
    gif = animation._animation_bytes(
        SimpleNamespace(transport_zones=None, population=None), values,
        zone_column="home_zone_id", mode="car", value_type="modal_share_delta",
        duration_ms=250, inner_zones_only=False, color_range=None, labels=True,
        width=2, height=2, max_labels=3, simplify_tolerance=None,
    )
    with Image.open(io.BytesIO(gif)) as result:
        assert result.n_frames == 2
        assert result.info["duration"] == 250
    assert titles == ["Iteration 1\nFull replanning\nGlobal delta: +5.00 pp",
                      "Iteration 2\nFull replanning\nGlobal delta: +10.00 pp"]


def test_animation_frames_show_replanning_scope_and_trip_count(monkeypatch):
    import io
    from types import SimpleNamespace

    import polars as pl
    from PIL import Image
    from mobility.trips.group_day_trips.results import animation

    seen = []

    class Maps:
        def __init__(self, *args, **kwargs):
            pass

        def metric(self, frame, **kwargs):
            seen.append(kwargs)
            def to_image(**options):
                output = io.BytesIO()
                Image.new("RGB", (2, 2)).save(output, format="PNG")
                return output.getvalue()
            return SimpleNamespace(to_image=to_image)

    monkeypatch.setattr(animation, "TransportZoneMaps", Maps)
    results = SimpleNamespace(transport_zones=None, population=None, parameters=SimpleNamespace(
        behavior_change=SimpleNamespace(scope_at=lambda step: SimpleNamespace(value="mode_replanning")),
    ))
    animation._animation_bytes(
        results, pl.DataFrame({"step": [7], "home_zone_id": ["a"], "gap": [3.0], "global_gap": [3.0]}),
        zone_column="home_zone_id", mode="car", value_type="n_trips_delta", duration_ms=250,
        inner_zones_only=True, color_range=5, labels=False, width=2, height=2,
        max_labels=3, simplify_tolerance=None,
    )
    assert seen[0]["frame_title"] == "Iteration 7\nMode replanning\nGlobal delta: +3 trips"
    assert seen[0]["legend_label"] == "Car trip count difference"
    assert seen[0]["range_color"] == (-5, 5)
