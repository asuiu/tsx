# /// script
# requires-python = ">=3.12"
# dependencies = ["plotly==7.2.0", "kaleido==1.5.2"]
# ///
"""Render the published measurements. Run with uv run docs/benchmarks/render.py."""

import csv
from collections import defaultdict
from pathlib import Path

import plotly.graph_objects as go  # pylint: disable=import-error
from plotly.subplots import make_subplots  # pylint: disable=import-error

ROOT = Path(__file__).resolve().parent
OPERATIONS = {"format": "Unix → ISO", "parse": "ISO → Unix", "unix": "Object → Unix", "compare": "Comparison (<)"}
COLORS = {"iTS": "#ad5423", "iTSms": "#15796e", "iTSns": "#465ab2"}


def load_samples(stem: str) -> dict[tuple[str, int, str, str], list[float]]:
    samples: dict[tuple[str, int, str, str], list[float]] = defaultdict(list)
    with (ROOT / f"{stem}.csv").open() as source:
        for row in csv.DictReader(source):
            if row["gil_enabled"] != str(stem == "ciso8601"):
                raise ValueError(f"Unexpected GIL state in {stem}.csv")
            samples[row["operation"], int(row["threads"]), row["unit"], row["implementation"]].append(float(row["ops_per_second"]))
    if any(len(values) != 6 for values in samples.values()):
        raise ValueError(f"Expected six samples per cell in {stem}.csv")
    return samples


def render(stem: str) -> None:
    samples = load_samples("datetime")
    ciso = stem == "ciso8601"
    references = load_samples(stem) if ciso else samples
    title = "ciso8601 (parse) and datetime (other operations)" if ciso else "datetime"
    legend = "tsx: GIL off   ·   ciso8601 import: GIL on" if ciso else "tsx and datetime: GIL off"

    fig = make_subplots(rows=1, cols=2, horizontal_spacing=0.15, subplot_titles=("1 thread", "30 threads"))
    for col, workers in enumerate((1, 30), 1):
        for name, color in COLORS.items():
            ratios = []
            details = []
            for op in OPERATIONS:
                candidate = samples[op, workers, name, name]
                rate = max(candidate)
                baseline = "ciso8601" if ciso and op == "parse" else "datetime"
                ref = max(references[op, workers, name, baseline])
                ratios.append(rate / ref)
                details.append([rate / 1e6, ref / 1e6, rate / ref])
            fig.add_trace(
                go.Bar(
                    name=name,
                    legendgroup=name,
                    showlegend=col == 1,
                    orientation="h",
                    base=1,
                    x=[ratio - 1 for ratio in ratios],
                    y=list(OPERATIONS.values()),
                    marker_color=color,
                    customdata=details,
                    text=[f"{ratio:.3f}×" if abs(ratio - 1) < 0.05 else f"{ratio:.2f}×" for ratio in ratios],
                    textposition="outside",
                    cliponaxis=False,
                    hovertemplate=(
                        "%{y} · " + str(workers) + " thread(s)<br>" + name + ": %{customdata[0]:.2f} M/s"
                        "<br>Reference: %{customdata[1]:.2f} M/s<br>Peak ratio: %{customdata[2]:.3f}×<extra></extra>"
                    ),
                ),
                row=1,
                col=col,
            )
        fig.add_vline(x=1, line_width=1.5, line_dash="dot", line_color="#364454", row=1, col=col)

    # Log spacing gives a halving and a doubling equal lengths on opposite sides of 1×.
    ticks = [0.5, 1, 2, 4, 8, 16, 32, 64]
    fig.update_xaxes(type="log", range=[-0.52, 1.98], tickvals=ticks, ticktext=[f"{tick}×" for tick in ticks], showgrid=True, gridcolor="#e2e8ec", zeroline=False)
    fig.update_yaxes(autorange="reversed", showgrid=False)
    fig.update_layout(
        template="plotly_white",
        width=980,
        height=650,
        barmode="group",
        bargap=0.30,
        title=dict(text=f"<b>Peak throughput relative to {title}</b>", x=0.04, y=0.97, font_size=20),
        font=dict(family="Arial, sans-serif", size=14, color="#26374a"),
        margin=dict(l=115, r=34, t=100, b=143),
        legend=dict(orientation="h", x=0, y=-0.14),
    )
    fig.add_annotation(
        text=f"1× = reference   ·   Higher is faster   ·   {legend}   ·   CPython 3.15.2t   ·   Intel Core Ultra 9 275HX",
        xref="paper",
        yref="paper",
        x=0,
        xanchor="left",
        y=0,
        yanchor="top",
        yshift=-105,
        showarrow=False,
        font_size=12,
    )
    fig.write_image(ROOT / f"{stem}.svg")
    fig.update_layout(autosize=True, width=None)
    fig.write_html(ROOT / f"{stem}.html", include_plotlyjs="cdn", div_id=f"{stem}-throughput", config={"displaylogo": False})


if __name__ == "__main__":
    render("datetime")
    render("ciso8601")
