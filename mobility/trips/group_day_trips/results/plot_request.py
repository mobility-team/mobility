class PlotRequest:
    """A figure to render after its metric has been computed."""

    def __init__(self, metric, render):
        self.metric = metric
        self.results = metric.results
        self.render = render

    def get(self):
        """Resolve this figure using the same execution path as a batch."""
        return self.results._execute_requests({"plot": self})["plot"]
