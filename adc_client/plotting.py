from __future__ import annotations

from typing import Iterable, List

import matplotlib

# Use non-interactive backend suitable for headless environments
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402


def plot_channels(
    channels: List[List[int]],
    output_path: str = "adc_plot.png",
    title: str = "ADC Channels",
) -> None:
    """Plot all non-empty channel series on a single figure and save to file."""
    plt.figure(figsize=(12, 6))

    for idx, samples in enumerate(channels):
        if not samples:
            continue
        plt.plot(range(len(samples)), samples, label=f"ch{idx}")

    plt.title(title)
    plt.xlabel("sample index")
    plt.ylabel("value (int8)")
    plt.grid(True, alpha=0.3)
    plt.legend()
    plt.tight_layout()
    plt.savefig(output_path, dpi=150)
