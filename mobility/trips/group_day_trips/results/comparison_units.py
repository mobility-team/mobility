"""Units shared by trip comparison tables and plots."""


def trip_comparison_unit(quantity, normalization):
    """Describe represented totals, per-person values, and shares."""
    if normalization == "metric_total":
        return "share"
    if normalization == "person_count":
        return {"trip_count": "trips per person", "travel_distance": "km per person",
                "travel_time": "hours per person"}[quantity]
    return {"trip_count": "represented trips", "travel_distance": "person-km",
            "travel_time": "person-hours"}[quantity]
