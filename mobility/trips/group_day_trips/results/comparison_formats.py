"""Views of already calculated comparison tables."""

import json

import plotly.graph_objects as go

from mobility.reports.theme import MOBILITY_COLORS, apply_report_layout


def comparison_markdown(values):
    """Keep every comparison column, including source and unavailable values."""
    def cell(value):
        if value is None:
            return "—"
        if isinstance(value, (list, dict)):
            value = json.dumps(value, ensure_ascii=False, sort_keys=True)
        return str(value).replace("|", "\\|").replace("\n", " ")

    header = "| " + " | ".join(map(cell, values.columns)) + " |"
    separator = "| " + " | ".join("---" for _ in values.columns) + " |"
    rows = ["| " + " | ".join(map(cell, row)) + " |" for row in values.iter_rows()]
    return "\n".join([header, separator, *rows])


def comparison_plot(values, *, metric, dimension, reference, normalize_by, width, height):
    """Plot the two values from each comparison row without filling missing values."""
    scope = [name for name in ("scenario", "sensitivity_case", "day_type", "step") if name in values.columns]
    if values.is_empty() or any(values[name].n_unique() != 1 for name in scope):
        raise ValueError("Comparison plots require one scenario, sensitivity case, day type and step.")
    if dimension is not None and values[dimension].n_unique() != values.height:
        raise ValueError("Comparison plots require one row per selected dimension.")
    labels = [str(value) if value is not None else "Unavailable" for value in values[dimension]] if dimension else ["All residents"]
    if len(labels) != values.height:
        raise ValueError("Comparison plots require one row per selected dimension.")
    gap_name = "gap_pp" if "gap_pp" in values.columns else "gap"
    gap_label = "Difference (pp)" if gap_name == "gap_pp" else "Difference"
    gaps = values[gap_name].to_list()
    statuses = values["reference_status"].to_list() if "reference_status" in values.columns else ["available"] * values.height
    details = [[gap, status] for gap, status in zip(gaps, statuses)]
    figure = go.Figure()
    figure.add_bar(name="Model", x=labels, y=values[metric].to_list(), marker_color=MOBILITY_COLORS["model"],
                   customdata=details, hovertemplate="%{x}<br>Model: %{y}<br>" + gap_label + ": %{customdata[0]}<br>Reference: %{customdata[1]}<extra></extra>")
    figure.add_bar(name=reference, x=labels, y=values[f"{metric}_reference"].to_list(), marker_color=MOBILITY_COLORS["survey"])
    apply_report_layout(figure, title="Comparison: " + metric.replace("_", " "))
    unit = {"trip_count": "trips", "travel_distance": "km", "travel_time": "hours"}
    quantity = next((name for name in unit if metric.startswith(name)), None)
    axis = "Share" if normalize_by == "metric_total" else unit.get(quantity, metric.replace("_", " "))
    if normalize_by == "person_count":
        axis += " per resident"
    figure.update_layout(
        width=width, height=height, barmode="group", yaxis_title=axis,
        margin={"l": 75, "r": 25, "t": 75, "b": 80},
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.02, "x": 0},
    )
    if normalize_by == "metric_total":
        figure.update_yaxes(tickformat=".0%")
    return figure
