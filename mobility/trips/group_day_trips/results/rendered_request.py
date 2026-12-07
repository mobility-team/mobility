class RenderedRequest:
    """A result view rendered after its shared metric is computed."""

    def __init__(self, metric, render, *, result_type="plot", explain_metadata=None):
        self.metric = metric
        self.results = metric.results
        self.render = render
        self.result_type = result_type
        self.explain_metadata = explain_metadata or {}

    def get(self):
        """Resolve this view using the same execution path as a batch."""
        return self.results._execute_requests({"plot": self})["plot"]
