"""Shared ordering, labels, and colors for transport-mode reports."""

import plotly.express as px


def _mode_label(mode: str) -> str:
    """Return a readable transport mode label."""
    if mode == "car":
        return "Car"
    if mode == "public_transport":
        return "Public transport"
    return mode.replace("_", " ").replace("/", " / ").capitalize()


def _ordered_modes(modes: list[str]) -> list[str]:
    """Return modes in a stable report order."""
    preferred_modes = [
        "walk",
        "bicycle",
        "public_transport",
        "walk/public_transport/walk",
        "car",
        "other",
    ]
    unique_modes = list(dict.fromkeys(modes))
    ordered_modes = [mode for mode in preferred_modes if mode in unique_modes]
    ordered_modes.extend(sorted(mode for mode in unique_modes if mode not in preferred_modes))
    return ordered_modes

def _mode_label_color_map(mode_labels: list[str]) -> dict[str, str]:
    """Return stable report colors for readable mode labels."""
    fixed_colors = {
        "Walk": "#5F7F73",
        "Bicycle": "#0B5A66",
        "Public transport": "#EF4B3E",
        "Walk / public transport / walk": "#F06A5A",
        "Car / public transport / walk": "#EF4B3E",
        "Bicycle / public transport / walk": "#D7191C",
        "Car": "#4D4D4D",
        "Carpool": "#8C8C8C",
        "Other": "#7E6F9A",
    }
    fallback_palette = (
        px.colors.qualitative.Safe
        + px.colors.qualitative.Bold
        + px.colors.qualitative.Set3
    )

    color_map: dict[str, str] = {}
    fallback_index = 0
    for mode_label in mode_labels:
        if mode_label in fixed_colors:
            color_map[mode_label] = fixed_colors[mode_label]
            continue

        while fallback_index < len(fallback_palette) and fallback_palette[fallback_index] in color_map.values():
            fallback_index += 1
        if fallback_index >= len(fallback_palette):
            fallback_index = 0
        color_map[mode_label] = fallback_palette[fallback_index]
        fallback_index += 1

    return color_map
