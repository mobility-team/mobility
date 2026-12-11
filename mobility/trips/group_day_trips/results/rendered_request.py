class RenderedRequest:
    """A result view rendered after its shared metric is computed."""

    def __init__(self, metric, render, *, result_type="plot", explain_metadata=None):
        self.metric = metric
        self.results = metric.results
        self.render = render
        self.result_type = result_type
        self.explain_metadata = explain_metadata or {}
