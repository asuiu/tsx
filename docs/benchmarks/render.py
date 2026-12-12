# /// script
# requires-python = ">=3.12"
# dependencies = ["plotly==7.2.0", "kaleido==1.5.2"]
# ///
"""Render the published measurements. Run with uv run docs/benchmarks/render.py."""

import csv
from collections import defaultdict
from pathlib import Path
from statistics import median

import plotly.graph_objects as go  # pylint: disable=import-error
from plotly.subplots import make_subplots  # pylint: disable=import-error

ROOT = Path(__file__).resolve().parent
OPERATIONS = {"format": "Unix ns to ISO", "parse": "ISO to Unix ns", "unix_ns": "Object to Unix ns", "compare": "Comparison (<)"}


def main() -> None:
    samples: dict[tuple[str, int, str], list[float]] = defaultdict(list)
    with (ROOT / "datetime.csv").open() as source:
        for row in csv.DictReader(source):
            samples[row["operation"], int(row["threads"]), row["implementation"]].append(float(row["ops_per_second"]))

    fig = make_subplots(rows=1, cols=2, horizontal_spacing=0.15, subplot_titles=("1 thread", "30 threads"))
    maximum = 1.0
    for col, workers in enumerate((1, 30), 1):
        for name, color in (("iTSus", "#15796e"), ("iTSns", "#465ab2")):
            ratios = []
            details = []
            for op in OPERATIONS:
                candidate = samples[op, workers, name]
                rate = median(candidate)
                ref = median(samples[op, workers, "datetime"])
                ratios.append(rate / ref)
                details.append([rate / 1e6, ref / 1e6, min(candidate) / 1e6, max(candidate) / 1e6])
            maximum = max(maximum, *ratios)
            fig.add_trace(
                go.Bar(
                    name=name,
                    legendgroup=name,
                    showlegend=col == 1,
                    orientation="h",
                    x=ratios,
                    y=list(OPERATIONS.values()),
                    marker_color=color,
                    customdata=details,
                    text=[f"{ratio:.2f}×" for ratio in ratios],
                    textposition="outside",
                    cliponaxis=False,
                    hovertemplate=(
                        "%{y} · " + str(workers) + " thread(s)<br>" + name + ": %{customdata[0]:.2f} M/s"
                        "<br>datetime: %{customdata[1]:.2f} M/s<br>Relative rate: %{x:.2f}×"
                        "<br>Sample range: %{customdata[2]:.2f}–%{customdata[3]:.2f} M/s<extra></extra>"
                    ),
                ),
                row=1,
                col=col,
            )
        fig.add_vline(x=1, line_width=1.5, line_dash="dot", line_color="#364454", row=1, col=col)

    fig.update_xaxes(range=[0, maximum * 1.22], ticksuffix="×", showgrid=True, gridcolor="#e2e8ec", zeroline=False)
    fig.update_yaxes(autorange="reversed", showgrid=False)
    fig.update_layout(
        template="plotly_white",
        width=980,
        height=520,
        barmode="group",
        bargap=0.30,
        title=dict(text="<b>Timestamp throughput relative to datetime</b>", x=0.04, y=0.97),
        font=dict(family="Arial, sans-serif", size=14, color="#26374a"),
        margin=dict(l=115, r=34, t=100, b=98),
        legend=dict(orientation="h", x=0, y=-0.20),
    )
    fig.add_annotation(
        text="1× = datetime   ·   Higher is faster   ·   CPython 3.15.2t, GIL off   ·   Intel Core Ultra 9 275HX",
        xref="paper",
        yref="paper",
        x=0,
        xanchor="left",
        y=-0.37,
        showarrow=False,
        font_size=12,
    )
    fig.write_image(ROOT / "datetime.svg")
    fig.update_layout(autosize=True, width=None)
    fig.write_html(ROOT / "datetime.html", include_plotlyjs="cdn", div_id="datetime-throughput", config={"displaylogo": False})


if __name__ == "__main__":
    main()
