"""Join paired replication values over a caller-provided group domain."""

import polars as pl


def paired_values(domain, current, reference, *, keys, value, reference_value, zero_columns=()):
    """Complete missing groups and calculate absolute and relative differences."""
    return (
        domain.join(current, on=keys, how="left").join(reference, on=keys, how="left")
        .with_columns(pl.col(value, reference_value, *zero_columns).fill_null(0.0))
        .with_columns(
            gap=pl.col(value) - pl.col(reference_value),
            relative_gap=pl.when(pl.col(reference_value) != 0)
                .then((pl.col(value) - pl.col(reference_value)) / pl.col(reference_value))
                .otherwise(None),
        )
    )
