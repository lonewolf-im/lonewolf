import math
from html import escape

WIDTH, HEIGHT = 800, 400
LEFT, RIGHT, TOP, BOTTOM = 72, 780, 126, 344
STYLE = """
text { font: 13px system-ui, -apple-system, "Segoe UI", Helvetica, Arial, sans-serif; fill: #59636e }
.title { font-size: 16px; font-weight: 600 }
.title, .name { fill: #1f2328 }
.card, .hollow { fill: #ffffff }
.grid { stroke: #e4e8ec }
.line0 { color: #1f6fd0 } .line1 { color: #c2500f } .line2 { color: #00836a }
@media (prefers-color-scheme: dark) {
text { fill: #9198a1 }
.title, .name { fill: #f0f6fc }
.card, .hollow { fill: #0d1117 }
.grid { stroke: #262c34 }
.line0 { color: #4a9bf0 } .line1 { color: #e5692c } .line2 { color: #00b795 }
}
"""


def chart(title, subtitle, unit, ticks, lines):
    """Draws p50 and p99 in milliseconds over a load, both on a log scale.

    Each line has a name, its points as (load, p50, p99), and the first load that was not delivered in full or None.
    """
    loads = [load for _, points, end in lines for load in [*(p[0] for p in points), end] if load]
    values = [value for _, points, _ in lines for point in points for value in point[1:]]
    # The axis starts and ends at a power of ten or at three times one.
    steps = [factor * 10.0 ** power for power in range(-3, 6) for factor in (1, 3)]
    low = max(step for step in steps if step <= min(values))
    high = min(step for step in steps if step >= max(values))
    ends = [end for *_, end in lines if end]
    # A name goes above its cross, or beside the last point without a cross or with another cross near it.
    above = [end and sum(max(end, other) < 1.3 * min(end, other) for other in ends) == 1 for *_, end in lines]
    margin = 24 if all(over or not name for over, (name, *_) in zip(above, lines)) else 64

    def scale(value, start, end, first, last):
        return first + (last - first) * math.log(value / start) / math.log(end / start)

    def x(load):
        return round(scale(load, min(loads), max(loads), LEFT + 48, RIGHT - margin), 1)

    def y(value):
        return round(scale(value, low, high, BOTTOM, TOP), 1)

    def text(across, down, content, kind="", anchor="start"):
        body.append(f'<text x="{across}" y="{down}" class="{kind}" text-anchor="{anchor}">{escape(content)}</text>')

    body = []
    text(20, 30, title, "title")
    text(20, 52, subtitle)
    text(20, 72, "Half of the measured times are shorter than p50, and 99% are shorter than p99.")
    for value in steps:
        if low <= value <= high:
            body.append(f'<path class="grid" d="M{LEFT} {y(value)}H{RIGHT}"/>')
            text(LEFT - 8, y(value) + 4, f"{value:,g}" + " ms" * (value == high), anchor="end")
    for load in [tick for tick in ticks if tick <= max(loads)]:
        text(x(load), BOTTOM + 20, f"{load:,}", anchor="middle")
    text((LEFT + RIGHT) / 2, BOTTOM + 40, unit, anchor="middle")
    some = ":" if len(ends) == len(lines) else ", if any:"
    text(20, TOP - 22, f"First load not delivered in full{some}" if ends else "Every load was delivered in full.")

    beside = []
    for number, (name, points, end) in enumerate(lines):
        body.append(f'<g class="line{number}" stroke="currentColor" stroke-width="2" fill="none">')
        for column, dash, dot in ((1, "", 'fill="currentColor"'), (2, ' stroke-dasharray="6 4"', 'class="hollow"')):
            path = "L".join(f"{x(point[0])} {y(point[column])}" for point in points)
            body.append(f'<path d="M{path}"{dash}/>')
            if end:
                body.append(f'<path d="M{x(points[-1][0])} {y(points[-1][column])}L{x(end)} {TOP - 18}" stroke-width="1"/>')
            body.extend(f'<circle cx="{x(point[0])}" cy="{y(point[column])}" r="3.5" {dot}/>' for point in points)
        if end:
            body.append(f'<path d="M{x(end) - 5} {TOP - 31}l10 10m0-10l-10 10"/>')
        body.append("</g>")
        if above[number]:
            text(x(end), TOP - 38, name or f"{end:,}", "name", "middle")
        elif name:
            beside.append((y(points[-1][1]), x(points[-1][0]), number, name))
    height = HEIGHT
    for down, across, number, name in sorted(beside, reverse=True):
        height = min(down, height - 14)
        body.append(f'<path class="line{number}" stroke="currentColor" d="M{across} {down}L{RIGHT - 52} {height}"/>')
        text(RIGHT - 50, height + 4, name, "name")
    for column, name in ((1, "p50"), (2, "p99")):
        starts = [y(points[0][column]) for _, points, _ in lines]
        text(LEFT + 38, round(sum(starts) / len(starts), 1) + 4, name, "name", "end")
    return "\n".join([
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{HEIGHT}" viewBox="0 0 {WIDTH} {HEIGHT}">',
        f"<title>{escape(title)}</title>", f"<style>{STYLE}</style>",
        f'<rect class="card" width="{WIDTH}" height="{HEIGHT}" rx="6"/>', *body, "</svg>\n"])
