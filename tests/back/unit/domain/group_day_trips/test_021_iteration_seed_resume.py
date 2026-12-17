import random

from batch_test_support import resolve_for_test
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.trips.group_day_trips.iterations.iteration_assets import IterationSeedsAsset


class SavedRandomState(InMemoryAsset):
    """Provide the random state restored from a completed step."""

    def __init__(self, state):
        super().__init__({"state": state})

    def create_and_get_asset(self):
        return None

    def get_rng_state(self):
        return self.state


def test_resumed_iteration_continues_the_random_sequence():
    initial_rng = random.Random(108)
    first = resolve_for_test(IterationSeedsAsset(
        previous_state=SavedRandomState(initial_rng.getstate()), iteration=1
    ))
    second = resolve_for_test(IterationSeedsAsset(
        previous_state=SavedRandomState(first["rng_state_after_sampling"]), iteration=2
    ))

    uninterrupted = random.Random(108)
    assert [
        first["activity_sequences"],
        first["destination_sequences"],
        second["activity_sequences"],
        second["destination_sequences"],
    ] == [uninterrupted.getrandbits(64) for _ in range(4)]
    assert second["rng_state_after_sampling"] == uninterrupted.getstate()
