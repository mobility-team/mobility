"""Request a GTFS audit as a batch asset."""

from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.transport.modes.public_transport.public_transport import PublicTransportMode


class GTFSAudit(InMemoryAsset):
    """Export GTFS inspection files and return their paths."""

    def __init__(self, public_transport):
        if not isinstance(public_transport, PublicTransportMode):
            raise TypeError("GTFSAudit needs a public transport mode.")
        super().__init__({"public_transport": public_transport})

    def bind_for_execution(self):
        mode = self.inputs["public_transport"]
        bound = mode.bind_for_execution()
        return self if bound is mode else GTFSAudit(bound)

    def create_and_get_asset(self):
        costs = self.inputs["public_transport"].inputs["travel_costs"]
        graph = costs.inputs["intermodal_graph"].inputs["public_transport_graph"]
        return graph.gtfs_router._audit_gtfs()
