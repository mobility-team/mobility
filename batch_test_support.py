import mobility


class _OutputTemplates:
    """Keep result tests concise while binding declarations to each model."""

    def __getattr__(self, name):
        def declare(*args, **kwargs):
            return lambda model: getattr(mobility.outputs, name)(model, *args, **kwargs)
        return declare


output_templates = _OutputTemplates()


def batch_for_model(model, declarations):
    """Bind named test requests to a model and return a normal batch."""
    return mobility.batch(**{name: declaration(model) for name, declaration in declarations.items()})


def resolve_for_test(value, *args, **kwargs):
    """Exercise internal asset reads in tests without restoring a public get API."""
    from mobility.runtime.assets.asset import Asset
    from mobility.runtime.assets.resolver import asset_resolution_context, get_current_asset_resolver
    from mobility.trips.group_day_trips.results.assets.metric import Metric
    from mobility.trips.group_day_trips.results.assets.scoped_tables import ScopedRunTable
    from mobility.trips.group_day_trips.results.rendered_request import RenderedRequest

    if isinstance(value, RenderedRequest):
        return value.results._execute_requests({"result": value})["result"]
    if isinstance(value, Metric):
        return value.results._execute_requests({"result": value})["result"]
    if isinstance(value, ScopedRunTable) and get_current_asset_resolver() is None:
        if value.results is not None:
            return value.results._execute_requests({"result": value})["result"]
        from mobility.runtime.assets.graph import asset_graph_key
        from mobility.trips.group_day_trips.results.simulation_runner import SimulationRunner
        with asset_resolution_context() as resolver:
            return SimulationRunner(requests=[value], resolver=resolver).execute()[asset_graph_key(value)]
    if isinstance(value, Asset):
        if get_current_asset_resolver() is not None:
            return value._get(*args, **kwargs)
        with asset_resolution_context():
            return value._get(*args, **kwargs)
    return value.get(*args, **kwargs)
