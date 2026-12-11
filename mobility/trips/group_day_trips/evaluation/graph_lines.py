"""Read a cached routing graph as ordered line endpoints."""

import polars as pl


def graph_lines(path_graph, *, public_transport=False) -> pl.DataFrame:
    """Resolve the graph and construct two ordered points for each edge."""
    path_graph._get()
    folder = path_graph.cache_path.parent
    graph_hash = path_graph.cache_path.stem.split("-")[0]
    edges = pl.read_parquet(folder / f"{graph_hash}data.parquet").with_row_index("edge_id")
    lookup = pl.read_parquet(folder / f"{graph_hash}dict.parquet")
    vertices = pl.read_parquet(folder.parent / f"{graph_hash}-vertices.parquet")
    if public_transport:
        vertices = vertices.with_columns(pl.col("vertex_id").cast(pl.Int32).cast(pl.String))

    endpoints = []
    for index, column in enumerate(("from", "to")):
        endpoints.append(
            edges.join(lookup, left_on=column, right_on="id")
            .join(vertices, left_on="ref", right_on="vertex_id")
            .select("edge_id", "x", "y")
            .with_columns(point_id=pl.lit(index, dtype=pl.UInt8))
        )
    lines = pl.concat(endpoints).join(
        edges.select("edge_id", pl.col("dist").alias("time")), on="edge_id",
    )
    if public_transport:
        # Shapely needs two endpoints per line and consecutive line IDs.
        lines = (lines.with_columns(pl.col("point_id").count().over("edge_id").alias("n_points"))
                 .filter(pl.col("n_points") == 2)
                 .with_columns((pl.col("edge_id").rank("dense").cast(pl.Int64) - 1).alias("edge_id")))
    return lines.sort(["edge_id", "point_id"])
