# /// script
# requires-python = ">=3.11"
# dependencies = ["fonttools==4.60.1", "skia-pathops==0.9.2", "brotli==1.2.0"]
# ///
"""Draw Halfopen, the typeface of the loadx documentation, and write its WOFF2 files.

Run it with ``make docs-font`` after changing a letter.

Every stroke follows the rule of an SCD2 version, ``[valid_from, valid_until)``: it starts with a
square cut and ends round. The Display cut also leaves a seam where a bowl would close, like one
version of a row ending as the next begins.

Letters are centre lines, not outlines. A stroke is a list of segments in font units:

- ``("M", x, y)`` start point and ``("L", x, y)`` straight line
- ``("H", x, y)`` quarter curve that leaves horizontally and arrives vertically
- ``("V", x, y)`` quarter curve that leaves vertically and arrives horizontally
- ``("C", x1, y1, x2, y2, x, y)`` cubic curve
"""

from __future__ import annotations

import math
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pathops
from fontTools.feaLib.builder import addOpenTypeFeaturesFromString
from fontTools.fontBuilder import FontBuilder
from fontTools.pens.transformPen import TransformPen
from fontTools.pens.ttGlyphPen import TTGlyphPen

OUTPUT = Path(__file__).resolve().parents[1] / "docs" / "assets" / "fonts"

FAMILY = "Halfopen"
UPM = 1000
X_HEIGHT = 520
CAP = 700
ASCENDER = 750
DESCENDER = -205
OVERSHOOT = 10
CONTRAST = 0.86  # Horizontal strokes are this much thinner than vertical ones.
TENSION = 0.6  # 0.55 draws a circle; higher is squarer.

Segment = tuple[Any, ...]


@dataclass(frozen=True)
class Cut:
    """One font file."""

    name: str
    family: str
    weight: int
    stem: int
    seam: int = 0
    spacing: int = 0


CUTS = [
    Cut("Regular", FAMILY, 400, 80),
    Cut("Bold", FAMILY, 700, 124, spacing=-4),
    Cut("Display", f"{FAMILY} Display", 700, 112, seam=34, spacing=-8),
]


def to_cubics(segments: list[Segment]) -> list[tuple[tuple[float, float], ...]]:
    """Expand the segment shorthand into cubic curves."""
    x, y = segments[0][1:]
    cubics: list[tuple[tuple[float, float], ...]] = []
    for kind, *args in segments[1:]:
        nx, ny = args[-2:]
        if kind == "L":
            c1, c2 = (x + (nx - x) / 3, y + (ny - y) / 3), (
                x + (nx - x) * 2 / 3,
                y + (ny - y) * 2 / 3,
            )
        elif kind == "H":
            c1, c2 = (x + (nx - x) * TENSION, y), (nx, ny - (ny - y) * TENSION)
        elif kind == "V":
            c1, c2 = (x, y + (ny - y) * TENSION), (nx - (nx - x) * TENSION, ny)
        else:
            c1, c2 = (args[0], args[1]), (args[2], args[3])
        cubics.append(((x, y), c1, c2, (nx, ny)))
        x, y = nx, ny
    return cubics


def split(
    cubic: tuple[tuple[float, float], ...], t: float
) -> tuple[tuple[float, float], ...]:
    """Return the part of a cubic before ``t``."""

    def mix(a: tuple[float, float], b: tuple[float, float]) -> tuple[float, float]:
        return a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t

    a, b, c, d = cubic
    ab, bc, cd = mix(a, b), mix(b, c), mix(c, d)
    abc, bcd = mix(ab, bc), mix(bc, cd)
    return a, ab, abc, mix(abc, bcd)


class Glyph:
    """Collects the strokes of one glyph as a filled outline."""

    def __init__(self, cut: Cut) -> None:
        self.cut = cut
        self.path = pathops.Path()

    def _merge(self, shape: pathops.Path) -> None:
        self.path = pathops.op(self.path, shape, pathops.PathOp.UNION)

    def stroke(
        self,
        *segments: Segment,
        seam: tuple[str, float] | None = None,
        end: str = "round",
        join: str = "miter",
        top: float | None = None,
        bottom: float | None = None,
        weight: float = 1.0,
    ) -> None:
        """Add a stroke with a square start.

        ``seam`` is ``(axis, position)`` of the line that the stroke closes against. ``top`` and
        ``bottom`` cut a diagonal level with the top or base line.
        """
        width = self.cut.stem * weight
        cubics = to_cubics(list(segments))
        if seam and self.cut.seam:
            cubics = self._open_seam(cubics, seam, width)
        path = pathops.Path()
        path.moveTo(*self._pen(cubics[0][0]))
        for _, c1, c2, point in cubics:
            path.cubicTo(*self._pen(c1), *self._pen(c2), *self._pen(point))
        joins = {
            "miter": pathops.LineJoin.MITER_JOIN,
            "round": pathops.LineJoin.ROUND_JOIN,
        }
        path.stroke(width, pathops.LineCap.BUTT_CAP, joins[join], 4)
        path.convertConicsToQuads()
        path.simplify()
        if top is not None or bottom is not None:
            high = 2000 if top is None else top / CONTRAST
            low = -2000 if bottom is None else bottom / CONTRAST
            path = pathops.op(
                path, box(-2000, low, 4000, high), pathops.PathOp.INTERSECTION
            )
        self._merge(path)
        if end == "round":
            x, y = self._pen(cubics[-1][3])
            self._merge(ellipse(x, y, width / 2))

    @staticmethod
    def _pen(point: tuple[float, float]) -> tuple[float, float]:
        return point[0], point[1] / CONTRAST

    def _open_seam(
        self, cubics: list[Any], seam: tuple[str, float], width: float
    ) -> list[Any]:
        axis, position = seam
        index = 0 if axis == "x" else 1
        # The round cap reaches half a stroke further; an "x" seam also clears half a stem.
        clearance = self.cut.seam + width * (1.0 if axis == "x" else CONTRAST)
        if axis == "start":
            index, clearance = 0, self.cut.seam + width / 2
        while cubics:
            for step in range(200, 0, -1):
                point = split(cubics[-1], step / 200)[-1]
                if abs(point[index] - position) >= clearance:
                    return [*cubics[:-1], split(cubics[-1], step / 200)]
            cubics = cubics[:-1]
        raise ValueError("The seam consumed the whole stroke")

    def dot(self, x: float, y: float, scale: float = 1.0) -> None:
        """Add a dot: the shortest possible interval, square on the left and round on the right."""
        half = self.cut.stem * 0.1
        self.stroke(
            ("M", x - half - self.cut.stem * 0.5 * scale, y),
            ("L", x + half, y),
            weight=1.2 * scale,
        )


def box(x0: float, y0: float, x1: float, y1: float) -> pathops.Path:
    path = pathops.Path()
    path.moveTo(x0, y0)
    path.lineTo(x1, y0)
    path.lineTo(x1, y1)
    path.lineTo(x0, y1)
    path.close()
    return path


def ellipse(x: float, y: float, radius: float) -> pathops.Path:
    path = pathops.Path()
    path.moveTo(x + radius, y)
    step = math.pi / 4
    control = radius / math.cos(step / 2)
    for i in range(8):
        middle, last = (i + 0.5) * step, (i + 1) * step
        path.quadTo(
            x + control * math.cos(middle),
            y + control * math.sin(middle),
            x + radius * math.cos(last),
            y + radius * math.sin(last),
        )
    path.close()
    return path


@dataclass(frozen=True)
class Lines:
    """Centre-line heights for one cut. ``o`` variants include overshoot for curves."""

    base: float
    x: float
    cap: float
    desc: float

    @classmethod
    def of(cls, cut: Cut) -> Lines:
        half = cut.stem * CONTRAST / 2
        return cls(half, X_HEIGHT - half, CAP - half, DESCENDER + half)

    @property
    def base_o(self) -> float:
        return self.base - OVERSHOOT

    @property
    def x_o(self) -> float:
        return self.x + OVERSHOOT

    @property
    def cap_o(self) -> float:
        return self.cap + OVERSHOOT


def ring(g: Glyph | Thin, w: float, top: float, bottom: float, x: float = 0) -> None:
    """Closed bowl that starts and ends at the top."""
    mid = (top + bottom) / 2
    g.stroke(
        ("M", x + w / 2, top),
        ("H", x, mid),
        ("V", x + w / 2, bottom),
        ("H", x + w, mid),
        ("V", x + w / 2, top),
        seam=("start", x + w / 2),
        end="round" if g.cut.seam else "flat",
    )


def bowl(g: Glyph, stem_x: float, far_x: float, top: float, bottom: float) -> None:
    """Bowl that leaves a stem near the top and returns to it near the bottom."""
    mid, centre = (top + bottom) / 2, (stem_x + far_x) / 2
    g.stroke(
        ("M", stem_x, mid),
        ("V", centre, top),
        ("H", far_x, mid),
        ("V", centre, bottom),
        ("H", stem_x, mid),
        seam=("x", stem_x),
        end="round" if g.cut.seam else "flat",
    )


def draw_lowercase(g: Glyph, name: str, m: Lines) -> bool:  # noqa: C901
    b, bo, x, xo, d = m.base, m.base_o, m.x, m.x_o, m.desc
    mid = (x + b) / 2
    w = 392.0
    s = g.cut.stem
    if name == "a":
        w = 345
        g.stroke(
            ("M", 25, x - 78),
            ("C", 60, x - 20, 105, xo, 172, xo),
            ("H", w, x - 160),
            ("L", w, b),
        )
        g.stroke(
            ("M", w, mid + 28),
            ("L", 150, mid + 28),
            ("H", 0, (mid + 28 + bo) / 2),
            ("V", 140, bo),
            ("C", 235, bo, w, bo + 40, w, b + 150),
            seam=("x", w),
            end="round" if g.cut.seam else "flat",
        )
    elif name == "b":
        g.stroke(("M", 0, ASCENDER), ("L", 0, b))
        bowl(g, 0, w, xo, bo)
    elif name == "c":
        g.stroke(
            ("M", 352, x - 92),
            ("C", 318, x - 28, 266, xo, 200, xo),
            ("H", 0, mid),
            ("V", 200, bo),
            ("C", 266, bo, 318, b + 26, 354, b + 84),
        )
    elif name == "d":
        g.stroke(("M", w, ASCENDER), ("L", w, b))
        bowl(g, w, 0, xo, bo)
    elif name == "e":
        start = s + g.cut.seam if g.cut.seam else 0
        y = mid + 4
        g.stroke(
            ("M", start - (s / 2 if g.cut.seam else 0), y),
            ("L", w, y),
            ("C", w, y + 135, w / 2 + 125, xo, w / 2, xo),
            ("H", 0, mid),
            ("V", w / 2 + 8, bo),
            ("C", w / 2 + 75, bo, w - 60, b + 18, w - 24, b + 70),
        )
    elif name == "f":
        top = ASCENDER - g.cut.stem * CONTRAST / 2
        g.stroke(("M", 215, top), ("L", 165, top), ("H", 0, top - 150), ("L", 0, b))
        g.stroke(("M", -100, x), ("L", 165, x))
    elif name == "g":
        bowl(g, w, 0, xo, bo)
        g.stroke(
            ("M", w, X_HEIGHT),
            ("L", w, d + 170),
            ("V", w / 2, d - 6),
            ("C", 125, d - 6, 75, d + 14, 38, d + 58),
        )
    elif name in "hn":
        w = 366
        g.stroke(("M", 0, ASCENDER if name == "h" else X_HEIGHT), ("L", 0, b))
        g.stroke(("M", 0, x - 160), ("V", 190, xo), ("H", w, x - 175), ("L", w, b))
    elif name in ("dotlessi", "i"):
        g.stroke(("M", 0, X_HEIGHT), ("L", 0, b))
        if name == "i":
            g.dot(s * 0.2, 680)
    elif name == "j":
        g.stroke(("M", 0, X_HEIGHT), ("L", 0, d + 130), ("V", -120, d), ("L", -140, d))
        g.dot(s * 0.2, 680)
    elif name == "k":
        g.stroke(("M", 0, ASCENDER), ("L", 0, b))
        g.stroke(
            ("M", 365, X_HEIGHT + 60), ("L", 0, mid - 98), top=X_HEIGHT, end="flat"
        )
        g.stroke(("M", 118, mid + 12), ("L", 345, b), end="round")
    elif name == "l":
        g.stroke(("M", 0, ASCENDER), ("L", 0, b + 120), ("V", 115, b), ("L", 130, b))
    elif name == "m":
        w = 312
        g.stroke(("M", 0, X_HEIGHT), ("L", 0, b))
        for start in (0, w):
            g.stroke(
                ("M", start, x - 160),
                ("V", start + 162, xo),
                ("H", start + w, x - 160),
                ("L", start + w, b),
            )
    elif name == "o":
        ring(g, 400, xo, bo)
    elif name == "p":
        g.stroke(("M", 0, X_HEIGHT), ("L", 0, d))
        bowl(g, 0, w, xo, bo)
    elif name == "q":
        g.stroke(("M", w, X_HEIGHT), ("L", w, d))
        bowl(g, w, 0, xo, bo)
    elif name == "r":
        g.stroke(("M", 0, X_HEIGHT), ("L", 0, b))
        g.stroke(("M", 0, x - 185), ("V", 175, x), ("L", 205, x))
    elif name == "s":
        w = 305
        upper, lower = x - (x - mid) * 0.52, b + (mid - b) * 0.54
        g.stroke(
            ("M", w - 8, x - 62),
            ("C", w - 50, x - 14, w - 100, xo, w / 2, xo),
            ("H", 12, upper),
            ("C", 12, upper - 150, w, lower + 150, w, lower),
            ("V", w / 2 - 5, bo),
            ("C", 90, bo, 36, b + 18, 0, b + 72),
        )
    elif name == "t":
        g.stroke(
            ("M", 0, X_HEIGHT + 145), ("L", 0, b + 130), ("V", 130, b), ("L", 172, b)
        )
        g.stroke(("M", -100, x), ("L", 172, x))
    elif name == "u":
        w = 366
        g.stroke(
            ("M", 0, X_HEIGHT), ("L", 0, b + 175), ("V", 176, bo), ("H", w, b + 160)
        )
        g.stroke(("M", w, X_HEIGHT), ("L", w, b))
    elif name == "v":
        zigzag(g, [0, 195, 390], X_HEIGHT, b)
    elif name == "w":
        zigzag(g, [0, 155, 310, 465, 620], X_HEIGHT, b)
    elif name == "x":
        cross(g, 345, X_HEIGHT, b)
    elif name == "y":
        g.stroke(*extend(0, X_HEIGHT, 200, b + 6), top=X_HEIGHT)
        g.stroke(*extend(390, X_HEIGHT, 107, d), top=X_HEIGHT)
    elif name == "z":
        g.stroke(("M", 0, x), ("L", 325, x), ("L", 0, b), ("L", 335, b), join="round")
    else:
        return False
    return True


def extend(x0: float, y0: float, x1: float, y1: float) -> list[Segment]:
    """Line that begins above ``y0`` so that ``top`` can cut it level."""
    k = 80 / (y0 - y1)
    return [("M", x0 - (x1 - x0) * k, y0 + 80), ("L", x1, y1)]


def zigzag(g: Glyph, xs: list[float], top: float, bottom: float) -> None:
    """Pairs of diagonals (v, w): each falling stroke starts square, and the last rise ends round."""
    high = top - g.cut.stem * CONTRAST / 2
    points: list[Segment] = [
        ("L", px, bottom if i % 2 else high) for i, px in enumerate(xs)
    ]
    head = extend(xs[0], top, xs[1], bottom)
    g.stroke(*head, *points[2:], top=top, join="round", end="flat")
    x, y = xs[-1], high
    g._merge(ellipse(x, y / CONTRAST, g.cut.stem / 2))


def cross(g: Glyph, w: float, top: float, bottom: float) -> None:
    g.stroke(*extend(0, top, w, bottom), top=top)
    g.stroke(*extend(w, top, 0, bottom), top=top)


def draw_uppercase(g: Glyph, name: str, m: Lines) -> bool:  # noqa: C901
    b, bo, c, co = m.base, m.base_o, m.cap, m.cap_o
    mid = (b + c) / 2
    s = g.cut.stem

    def stem(x: float = 0) -> None:
        g.stroke(("M", x, CAP), ("L", x, b))

    def lobe(top: float, bottom: float, far: float) -> None:
        radius = (top - bottom) / 2
        g.stroke(
            ("M", 0, top),
            ("L", far - radius * 1.1, top),
            ("H", far, top - radius),
            ("V", far - radius * 1.1, bottom),
            ("L", 0, bottom),
            seam=("x", 0),
            end="round" if g.cut.seam else "flat",
        )

    if name == "A":
        g.stroke(("M", 275, c), ("L", 0, b))
        g.stroke(("M", 275, c), ("L", 550, b))
        g._merge(ellipse(275, c / CONTRAST, s / 2))
        g.stroke(("M", 90, 215), ("L", 460, 215), end="flat")
    elif name == "B":
        split_y = mid + 18
        lobe(c, split_y, 365)
        lobe(split_y, b, 400)
        # The lobes overlap the stem's rounded foot, so B keeps a square one.
        g.stroke(("M", 0, CAP), ("L", 0, 0), end="flat")
    elif name in ("C", "G"):
        w = 560
        tail: list[Segment] = [("C", w - 170, bo, w - 92, b + 38, w - 42, b + 118)]
        if name == "G":
            tail = [("H", w, mid - 95), ("L", w, mid - 30), ("L", 330, mid - 30)]
        g.stroke(
            ("M", w - 45, c - 125),
            ("C", w - 95, c - 40, w - 170, co, 285, co),
            ("H", 0, mid),
            ("V", 285, bo),
            *tail,
        )
    elif name == "D":
        g.stroke(
            ("M", 0, c),
            ("L", 190, c),
            ("H", 510, mid),
            ("V", 190, b),
            ("L", 0, b),
            seam=("x", 0),
            end="round" if g.cut.seam else "flat",
        )
        g.stroke(("M", 0, CAP), ("L", 0, 0), end="flat")
    elif name == "E":
        g.stroke(("M", 385, c), ("L", 0, c), ("L", 0, b), ("L", 390, b))
        g.stroke(("M", 0, mid + 10), ("L", 335, mid + 10))
    elif name == "F":
        g.stroke(("M", 385, c), ("L", 0, c), ("L", 0, b))
        g.stroke(("M", 0, mid - 5), ("L", 325, mid - 5))
    elif name == "H":
        stem()
        stem(485)
        g.stroke(("M", 0, mid + 8), ("L", 485, mid + 8), end="flat")
    elif name == "I":
        stem()
    elif name == "J":
        g.stroke(
            ("M", 285, CAP),
            ("L", 285, b + 175),
            ("V", 135, bo),
            ("C", 70, bo, 25, b + 30, 0, b + 85),
        )
    elif name == "K":
        stem()
        g.stroke(*extend(440, CAP, 0, mid - 116), top=CAP, end="flat")
        g.stroke(("M", 150, mid + 30), ("L", 455, b))
    elif name == "L":
        g.stroke(("M", 0, CAP), ("L", 0, b), ("L", 365, b))
    elif name == "M":
        stem()
        stem(620)
        g.stroke(*extend(0, CAP, 310, 150), top=CAP)
        g.stroke(*extend(620, CAP, 310, 150), top=CAP)
    elif name == "N":
        stem()
        stem(500)
        g.stroke(*extend(0, CAP, 500, b), top=CAP)
    elif name in ("O", "Q"):
        ring(g, 610, co, bo)
        if name == "Q":
            g.stroke(("M", 375, 205), ("L", 590, b - 20))
    elif name in ("P", "R"):
        stem()
        low = mid - 40
        lobe(c, low, 400)
        if name == "R":
            g.stroke(("M", 205, low), ("L", 415, b))
    elif name == "S":
        w = 425
        upper, lower = c - (c - mid) * 0.5, b + (mid - b) * 0.53
        g.stroke(
            ("M", w - 18, c - 95),
            ("C", w - 70, c - 25, w - 140, co, w / 2 + 5, co),
            ("H", 15, upper),
            ("C", 15, upper - 195, w, lower + 195, w, lower),
            ("V", w / 2 - 5, bo),
            ("C", 125, bo, 50, b + 32, 0, b + 108),
        )
    elif name == "T":
        g.stroke(("M", -255, c), ("L", 235, c))
        stem()
    elif name == "U":
        g.stroke(
            ("M", 0, CAP),
            ("L", 0, b + 240),
            ("V", 245, bo),
            ("H", 490, b + 240),
            ("L", 490, CAP - s * 0.43),
        )
    elif name == "V":
        zigzag(g, [0, 265, 530], CAP, b)
    elif name == "W":
        zigzag(g, [0, 205, 410, 615, 820], CAP, b)
    elif name == "X":
        cross(g, 465, CAP, b)
    elif name == "Y":
        g.stroke(*extend(0, CAP, 250, mid - 40), top=CAP)
        g.stroke(*extend(500, CAP, 250, mid - 40), top=CAP)
        g.stroke(("M", 250, mid - 40), ("L", 250, b))
    elif name == "Z":
        g.stroke(("M", 0, c), ("L", 440, c), ("L", 0, b), ("L", 455, b), join="round")
    else:
        return False
    return True


def draw_digit(g: Glyph, name: str, m: Lines) -> bool:  # noqa: C901
    b, bo, c, co = m.base, m.base_o, m.cap, m.cap_o
    mid = (b + c) / 2
    w = 400.0
    if name == "zero":
        ring(g, w, co, bo)
        g.dot(w / 2 + g.cut.stem * 0.2, mid, 0.85)
    elif name == "one":
        g.stroke(("M", 0, c - 105), ("L", 165, c), join="round")
        g.stroke(("M", 165, CAP), ("L", 165, b))
    elif name == "two":
        g.stroke(
            ("M", 5, c - 130),
            ("C", 30, c - 45, 95, co, 190, co),
            ("H", 372, c - 165),
            ("C", 372, c - 330, 150, b + 190, 0, b),
            ("L", 392, b),
            join="round",
        )
    elif name == "three":
        g.stroke(
            ("M", 12, c - 95),
            ("C", 50, c - 30, 105, co, 180, co),
            ("H", 350, c - 145),
            ("V", 165, mid + 28),
            end="flat",
        )
        g.stroke(
            ("M", 130, mid + 28),
            ("L", 180, mid + 28),
            ("H", 385, b + 170),
            ("V", 185, bo),
            ("C", 95, bo, 35, b + 40, 0, b + 112),
        )
    elif name == "four":
        g.stroke(("M", 300, CAP), ("L", 300, b))
        g.stroke(
            ("M", 262, CAP + 40), ("L", 0, 185), ("L", 420, 185), top=CAP, join="round"
        )
    elif name == "five":
        g.stroke(
            ("M", 355, c),
            ("L", 50, c),
            ("L", 28, mid + 25),
            ("C", 70, mid + 75, 125, mid + 92, 190, mid + 92),
            ("H", 392, b + 195),
            ("V", 185, bo),
            ("C", 95, bo, 38, b + 32, 0, b + 95),
        )
    elif name == "six":
        top = mid + 72
        g.stroke(
            ("M", 305, CAP + 30),
            ("C", 150, mid + 150, 0, mid + 40, 0, (top + bo) / 2),
            ("V", w / 2, bo),
            ("H", w, (top + bo) / 2),
            ("V", w / 2, top),
            ("H", 0, (top + bo) / 2),
            seam=("x", 0),
            end="round" if g.cut.seam else "flat",
            top=CAP,
        )
    elif name == "seven":
        g.stroke(("M", 0, c), ("L", 385, c), ("L", 120, b), join="round")
    elif name == "eight":
        ring(g, 340, co, mid + 28, x=30)
        ring(g, w, mid + 28, bo)
    elif name == "nine":
        low = mid - 72
        g.stroke(
            ("M", w, (co + low) / 2),
            ("V", w / 2, co),
            ("H", 0, (co + low) / 2),
            ("V", w / 2, low),
            ("H", w, (co + low) / 2),
            seam=("x", w),
            end="round" if g.cut.seam else "flat",
        )
        g.stroke(("M", w, (co + low) / 2), ("C", w, mid - 40, 250, mid - 150, 110, b))
    else:
        return False
    return True


def draw_symbol(g: Glyph, name: str, m: Lines) -> bool:  # noqa: C901
    b, c = m.base, m.cap
    mid = (b + c) / 2
    s = g.cut.stem
    math_y = 310.0
    dot_y = s * CONTRAST * 0.6
    thin = 0.85

    def comma(x: float, y: float) -> None:
        g.stroke(("M", x, y), ("L", x - 45, y - 125))

    if name == "period":
        g.dot(0, dot_y)
    elif name in ("comma", "quotesinglbase"):
        comma(0, 90)
    elif name == "colon":
        g.dot(0, dot_y)
        g.dot(0, X_HEIGHT - dot_y - 40)
    elif name == "semicolon":
        comma(0, 90)
        g.dot(0, X_HEIGHT - dot_y - 40)
    elif name in ("periodcentered", "bullet"):
        g.dot(0, math_y, 1.0 if name == "periodcentered" else 1.7)
    elif name == "ellipsis":
        for i in range(3):
            g.dot(i * 230, dot_y)
    elif name == "exclam":
        g.stroke(("M", 0, CAP), ("L", 0, 230))
        g.dot(s * 0.2, dot_y)
    elif name == "question":
        g.stroke(
            ("M", 0, c - 95),
            ("C", 35, c - 30, 90, c + 10, 165, c + 10),
            ("H", 335, c - 155),
            ("C", 335, mid + 40, 165, mid + 45, 165, 230),
        )
        g.dot(165 + s * 0.2, dot_y)
    elif name in ("quotesingle", "quotedbl"):
        for i in range(1 if name == "quotesingle" else 2):
            g.stroke(("M", i * 150, ASCENDER), ("L", i * 150, ASCENDER - 190))
    elif name in ("quoteright", "quotedblright"):
        for i in range(1 if name == "quoteright" else 2):
            comma(i * 165, ASCENDER)
    elif name in ("quoteleft", "quotedblleft"):
        for i in range(1 if name == "quoteleft" else 2):
            g.stroke(("M", i * 165, ASCENDER), ("L", i * 165 + 45, ASCENDER - 125))
    elif name in ("hyphen", "endash", "emdash"):
        g.stroke(
            ("M", 0, 270),
            ("L", {"hyphen": 210, "endash": 400, "emdash": 780}[name], 270),
        )
    elif name == "underscore":
        g.stroke(("M", 0, -70), ("L", 460, -70), weight=thin)
    elif name in ("plus", "minus", "plusminus"):
        g.stroke(("M", 0, math_y), ("L", 400, math_y), weight=thin)
        if name != "minus":
            g.stroke(("M", 215, math_y + 205), ("L", 215, math_y - 185), weight=thin)
        if name == "plusminus":
            g.stroke(("M", 0, 40), ("L", 400, 40), weight=thin)
    elif name == "equal":
        for y in (math_y + 85, math_y - 85):
            g.stroke(("M", 0, y), ("L", 400, y), weight=thin)
    elif name == "multiply":
        g.stroke(("M", 0, math_y + 145), ("L", 290, math_y - 145), weight=thin)
        g.stroke(("M", 290, math_y + 145), ("L", 0, math_y - 145), weight=thin)
    elif name in ("less", "greater"):
        x0, x1 = (390, 0) if name == "less" else (0, 390)
        g.stroke(
            ("M", x0, math_y + 185),
            ("L", x1, math_y),
            ("L", x0, math_y - 185),
            join="round",
            weight=thin,
        )
    elif name in ("lessequal", "greaterequal"):
        x0, x1 = (390, 0) if name == "lessequal" else (0, 390)
        g.stroke(
            ("M", x0, math_y + 235),
            ("L", x1, math_y + 80),
            ("L", x0, math_y - 75),
            join="round",
            weight=thin,
        )
        g.stroke(("M", 0, 45), ("L", 390, 45), weight=thin)
    elif name in ("guilsinglleft", "guilsinglright", "guillemotleft", "guillemotright"):
        left = name.endswith("left")
        for i in range(2 if name.startswith("guille") else 1):
            x0, x1 = (i * 190 + 145, i * 190) if left else (i * 190, i * 190 + 145)
            g.stroke(
                ("M", x0, 430),
                ("L", x1, 275),
                ("L", x0, 120),
                join="round",
                weight=thin,
            )
    elif name in ("slash", "fraction"):
        g.stroke(("M", 315, ASCENDER), ("L", 0, -70), weight=thin)
    elif name == "backslash":
        g.stroke(("M", 0, ASCENDER), ("L", 315, -70), weight=thin)
    elif name in ("bar", "brokenbar"):
        g.stroke(("M", 0, ASCENDER + 20), ("L", 0, -150), weight=thin)
    elif name in ("parenleft", "parenright"):
        x0, x1 = (145, 0) if name == "parenleft" else (0, 145)
        g.stroke(
            ("M", x0, ASCENDER + 10),
            ("C", x1 + (x0 - x1) * 0.1, 560, x1, 440, x1, 300),
            ("C", x1, 160, x1 + (x0 - x1) * 0.1, 40, x0, -140),
        )
    elif name in ("bracketleft", "bracketright"):
        x0, x1 = (150, 0) if name == "bracketleft" else (0, 150)
        g.stroke(
            ("M", x0, ASCENDER - 20),
            ("L", x1, ASCENDER - 20),
            ("L", x1, -120),
            ("L", x0, -120),
            weight=thin,
        )
    elif name in ("braceleft", "braceright"):
        flip = 1 if name == "braceleft" else -1
        g.stroke(
            ("M", 95 * flip, ASCENDER - 20),
            ("C", 20 * flip, ASCENDER - 20, 0, ASCENDER - 60, 0, 600),
            ("L", 0, 430),
            ("C", 0, 350, -30 * flip, 315, -95 * flip, 315),
            ("C", -30 * flip, 315, 0, 280, 0, 200),
            ("L", 0, 30),
            ("C", 0, -80, 20 * flip, -120, 95 * flip, -120),
            weight=thin,
            join="round",
        )
    elif name == "asterisk":
        for i in range(3):
            angle = math.radians(90 - i * 60)
            dx, dy = 165 * math.cos(angle), 165 * math.sin(angle)
            g.stroke(("M", -dx, 590 + dy), ("L", dx, 590 - dy), weight=0.7)
    elif name == "asciicircum":
        g.stroke(
            ("M", 0, 430), ("L", 170, 680), ("L", 340, 430), join="round", weight=thin
        )
    elif name == "asciitilde":
        g.stroke(
            ("M", 0, 270),
            ("C", 60, 390, 135, 385, 210, 315),
            ("C", 285, 245, 360, 240, 420, 360),
            weight=thin,
        )
    elif name == "numbersign":
        for x in (150, 335):
            g.stroke(("M", x + 45, CAP), ("L", x - 45, b), weight=thin)
        for y in (455, 235):
            g.stroke(("M", 0, y), ("L", 485, y), weight=thin)
    elif name == "percent":
        for x, y in ((0, 420), (390, 0)):
            ring(Thin(g), 210, y + 280 - s * 0.36, y + s * 0.36, x)
        g.stroke(("M", 480, CAP), ("L", 120, b), weight=0.8)
    elif name == "ampersand":
        g.stroke(
            ("M", 520, b),
            ("L", 130, c - 235),
            ("C", 40, c - 130, 85, m.cap_o, 215, m.cap_o),
            ("C", 370, m.cap_o, 385, c - 175, 240, c - 260),
            ("C", 80, mid - 5, 0, mid - 85, 0, b + 160),
            ("V", 200, m.base_o),
            ("C", 370, m.base_o, 480, 140, 495, 345),
            weight=0.94,
            join="round",
        )
    elif name == "at":
        thin_pen = 0.75
        y = 270.0
        g.stroke(
            ("M", 520, y + 165),
            ("L", 520, y - 60),
            ("V", 600, y - 135),
            ("H", 720, y + 30),
            ("V", 365, 655),
            ("H", 0, 255),
            ("V", 375, -125),
            ("C", 470, -125, 540, -105, 600, -70),
            weight=thin_pen,
        )
        g.stroke(
            ("M", 520, y + 10),
            ("V", 370, y + 155),
            ("H", 215, y + 5),
            ("V", 365, y - 140),
            ("H", 520, y + 10),
            weight=thin_pen,
            end="flat",
        )
    elif name == "dollar":
        draw_uppercase(g, "S", m)
        g.stroke(("M", 215, CAP + 85), ("L", 215, -85), weight=0.7)
    elif name == "copyright":
        thin_g = Thin(g)
        ring(thin_g, 640, c, b)
        g.stroke(
            ("M", 435, mid + 85),
            ("C", 405, mid + 130, 370, mid + 148, 325, mid + 148),
            ("H", 180, mid),
            ("V", 325, mid - 148),
            ("C", 370, mid - 148, 405, mid - 130, 437, mid - 82),
            weight=0.7,
        )
    elif name == "degree":
        ring(Thin(g), 190, c, c - 180)
    elif name in ("arrowright", "arrowleft", "arrowup", "arrowdown"):
        arrow(g, name, math_y, thin)
    else:
        return False
    return True


def arrow(g: Glyph, name: str, y: float, weight: float) -> None:
    turns = {
        "arrowright": (1, 0),
        "arrowup": (0, 1),
        "arrowleft": (-1, 0),
        "arrowdown": (0, -1),
    }
    cos, sin = turns[name]

    def turn(kind: str, px: float, py: float) -> Segment:
        return kind, px * cos - py * sin, y + px * sin + py * cos

    g.stroke(turn("M", -290, 0), turn("L", 270, 0), weight=weight, end="flat")
    g.stroke(
        turn("M", 90, 190),
        turn("L", 280, 0),
        turn("L", 90, -190),
        join="round",
        weight=weight,
    )


class Thin:
    """Adapter that draws another glyph's strokes at a lighter weight."""

    def __init__(self, glyph: Glyph, weight: float = 0.75) -> None:
        self.glyph, self.weight = glyph, weight
        self.cut = Cut(
            glyph.cut.name, glyph.cut.family, glyph.cut.weight, glyph.cut.stem
        )

    def stroke(self, *segments: Segment, **options: Any) -> None:
        options.pop("seam", None)
        self.glyph.stroke(*segments, weight=self.weight, **options)


def draw_accent(g: Glyph, name: str) -> bool:
    """Marks are centred on x=0 above the x-height."""
    if name in ("gravecomb", "acutecomb"):
        way = 1 if name == "gravecomb" else -1
        g.stroke(("M", -65 * way, 725), ("L", 45 * way, 625), weight=0.85)
    elif name in ("circumflexcomb", "caroncomb"):
        low, high = (620, 715) if name == "circumflexcomb" else (715, 620)
        g.stroke(
            ("M", -115, low), ("L", 0, high), ("L", 115, low), join="round", weight=0.8
        )
    elif name == "dieresiscomb":
        g.dot(-90, 665, 0.9)
        g.dot(125, 665, 0.9)
    elif name == "tildecomb":
        g.stroke(
            ("M", -135, 635),
            ("C", -90, 725, -45, 700, 0, 670),
            ("C", 45, 640, 90, 615, 135, 705),
            weight=0.75,
        )
    elif name == "ringcomb":
        ring(Thin(g), 130, 755, 625, -65)
    elif name == "cedillacomb":
        g.stroke(
            ("M", 10, 20),
            ("L", 10, -70),
            ("C", 90, -80, 80, -175, -70, -165),
            weight=0.7,
            join="round",
        )
    else:
        return False
    return True


SYMBOLS = {
    "!": "exclam", '"': "quotedbl", "#": "numbersign", "$": "dollar", "%": "percent", "&": "ampersand",
    "'": "quotesingle", "(": "parenleft", ")": "parenright", "*": "asterisk", "+": "plus", ",": "comma",
    "-": "hyphen", ".": "period", "/": "slash", ":": "colon", ";": "semicolon", "<": "less", "=": "equal",
    ">": "greater", "?": "question", "@": "at", "[": "bracketleft", "\\": "backslash", "]": "bracketright",
    "^": "asciicircum", "_": "underscore", "`": "grave", "{": "braceleft", "|": "bar", "}": "braceright",
    "~": "asciitilde", "\u00a9": "copyright", "\u00b0": "degree", "\u00b1": "plusminus", "\u00b7": "periodcentered",
    "\u00d7": "multiply", "\u00ab": "guillemotleft", "\u00bb": "guillemotright", "\u2013": "endash",
    "\u2014": "emdash", "\u2018": "quoteleft", "\u2019": "quoteright", "\u201c": "quotedblleft",
    "\u201d": "quotedblright", "\u2022": "bullet", "\u2026": "ellipsis", "\u2039": "guilsinglleft",
    "\u203a": "guilsinglright", "\u2190": "arrowleft", "\u2191": "arrowup", "\u2192": "arrowright",
    "\u2193": "arrowdown", "\u2212": "minus", "\u2264": "lessequal", "\u2265": "greaterequal",
}  # fmt: skip
DIGITS = [
    "zero",
    "one",
    "two",
    "three",
    "four",
    "five",
    "six",
    "seven",
    "eight",
    "nine",
]
MARKS = {
    "gravecomb": "\u0300", "acutecomb": "\u0301", "circumflexcomb": "\u0302", "tildecomb": "\u0303",
    "dieresiscomb": "\u0308", "ringcomb": "\u030a", "caroncomb": "\u030c", "cedillacomb": "\u0327",
}  # fmt: skip
ACCENTED = "ÀÁÂÃÄÅÇÈÉÊËÌÍÎÏÑÒÓÔÕÖÙÚÛÜÝàáâãäåçèéêëìíîïñòóôõöùúûüýÿČčĚěŘřŠšŽž"

# Side bearings: straight sides need more room than round ones, and diagonals least.
STRAIGHT_LEFT = set("bhiklmnpruBDEFHIKLMNPRU") | {"dotlessi", "bar", "bracketleft"}
STRAIGHT_RIGHT = set("adghiqmnuHIJMNU") | {"dotlessi", "bar", "bracketright"}
OPEN_SIDES = set("vwxyzkrtfsVWXYZKTAFLESjJ") | {"slash", "backslash"}

KERNING = """
@round = [c d e g o q];
@diagonal = [v w y];
feature kern {
    pos [T Y V W] @round -58;
    pos [T Y] [a s u n m r p] -48;
    pos [V W A] [a] -20;
    pos A [T V W Y quoteright quotesingle] -52;
    pos [T V W Y] A -52;
    pos L [T V W Y quoteright quotesingle] -62;
    pos A @diagonal -24;
    pos [F P T V W Y] [period comma ellipsis] -78;
    pos [v w y r f] [period comma ellipsis] -48;
    pos @diagonal @round -8;
    pos @round @diagonal -6;
    pos r @round -10;
    pos k @round -14;
    pos [f t] [t f] -8;
    pos [r f] [quoteright quotesingle] 30;
} kern;
"""


def side_bearings(name: str, cut: Cut) -> tuple[float, float]:
    # Bold counters are smaller, so its letters also sit closer together.
    tight = (cut.stem - 80) * 0.22

    def one(straight: set[str]) -> float:
        if name in straight:
            base = 72.0
        elif name in OPEN_SIDES:
            base = 26.0
        elif name in SYMBOLS.values():
            base = 58.0
        else:
            base = 46.0
        return max(base - tight + cut.spacing, 8)

    return one(STRAIGHT_LEFT), one(STRAIGHT_RIGHT)


def draw(name: str, cut: Cut) -> pathops.Path:
    glyph, lines = Glyph(cut), Lines.of(cut)
    drawers = (draw_lowercase, draw_uppercase, draw_digit, draw_symbol)
    if not any(drawer(glyph, name, lines) for drawer in drawers) and not draw_accent(
        glyph, name
    ):
        raise KeyError(name)
    glyph.path.simplify(clockwise=True)
    return glyph.path


class FontWriter:
    """Turns drawn paths into a font file."""

    def __init__(self, cut: Cut) -> None:
        self.cut = cut
        self.glyphs: dict[str, Any] = {}
        self.metrics: dict[str, tuple[int, int]] = {}
        self.cmap: dict[int, str] = {}

    def add(
        self,
        name: str,
        path: pathops.Path,
        advance: float | None = None,
        shift: float = 0,
    ) -> None:
        pen = TTGlyphPen(None)
        path.draw(TransformPen(pen, (1, 0, 0, CONTRAST, shift, 0)))
        glyph = pen.glyph()
        self.glyphs[name] = glyph
        glyph.recalcBounds(None)
        self.metrics[name] = (round(advance or 0), getattr(glyph, "xMin", 0))

    def add_spaced(self, name: str, char: str = "") -> None:
        path = draw(name, self.cut)
        x0, _, x1, _ = path.bounds
        left, right = side_bearings(name, self.cut)
        if (
            name == "j"
        ):  # Space the stem, and let the tail reach under the previous letter.
            left = 72 - (-self.cut.stem / 2 - x0)
        if name in DIGITS:  # Tabular, so dates and numbers line up in tables.
            advance = 570.0 + (self.cut.stem - 80) * 0.5
            left = (advance - (x1 - x0)) / 2
        else:
            advance = left + x1 - x0 + right
        self.add(name, path, advance, left - x0)
        if char:
            self.cmap[ord(char)] = name

    def add_accented(self, char: str) -> None:
        base_char, mark_char = decompose(char)
        base = "dotlessi" if base_char == "i" else base_char
        mark = next(name for name, value in MARKS.items() if value == mark_char)
        glyph, advance = self.glyphs[base], self.metrics[base][0]
        lift = (CAP - X_HEIGHT) if base_char.isupper() and mark != "cedillacomb" else 0
        pen = TTGlyphPen({**self.glyphs})
        pen.addComponent(base, (1, 0, 0, 1, 0, 0))
        pen.addComponent(mark, (1, 0, 0, 1, round((glyph.xMin + glyph.xMax) / 2), lift))
        name = f"uni{ord(char):04X}"
        self.glyphs[name] = pen.glyph()
        self.metrics[name] = (advance, glyph.xMin)
        self.cmap[ord(char)] = name

    def build(self) -> None:
        self.add(".notdef", notdef(), 560)
        self.add("space", pathops.Path(), 250)
        self.cmap.update({0x20: "space", 0xA0: "space"})
        for code in [*range(ord("a"), ord("z") + 1), *range(ord("A"), ord("Z") + 1)]:
            self.add_spaced(chr(code), chr(code))
        self.add_spaced("dotlessi", "\u0131")
        for value, name in enumerate(DIGITS):
            self.add_spaced(name, str(value))
        for name, char in MARKS.items():
            self.add(name, draw(name, self.cut))
            self.cmap[ord(char)] = name
        for char, name in SYMBOLS.items():
            if name == "grave":
                self.add(name, draw("gravecomb", self.cut), 320, 160)
                self.cmap[ord(char)] = name
            else:
                self.add_spaced(name, char)
        for char in ACCENTED:
            self.add_accented(char)

    def save(self, folder: Path) -> Path:
        cut = self.cut
        builder = FontBuilder(UPM, isTTF=True)
        builder.setupGlyphOrder(list(self.glyphs))
        builder.setupCharacterMap(self.cmap)
        builder.setupGlyf(self.glyphs)
        builder.setupHorizontalMetrics(self.metrics)
        ascent, descent = 960, -260
        builder.setupHorizontalHeader(ascent=ascent, descent=descent)
        style = "Bold" if cut.weight == 700 else "Regular"
        builder.setupNameTable(
            {
                "familyName": cut.family,
                "styleName": style,
                "fullName": f"{FAMILY} {cut.name}",
                "psName": f"{FAMILY}-{cut.name}",
                "version": "Version 1.000",
                "description": "Drawn for the loadx documentation.",
            }
        )
        builder.setupOS2(
            sTypoAscender=ascent, sTypoDescender=descent, sTypoLineGap=0, usWinAscent=1000, usWinDescent=300,
            sxHeight=X_HEIGHT, sCapHeight=CAP, usWeightClass=cut.weight,
            fsSelection=0x20 if style == "Bold" else 0x40,
        )  # fmt: skip
        builder.setupPost()
        addOpenTypeFeaturesFromString(builder.font, KERNING)
        builder.font["head"].macStyle = 1 if style == "Bold" else 0
        # Fixed dates keep rebuilds byte-identical.
        builder.font["head"].created = builder.font["head"].modified = 3881865600
        builder.font.recalcTimestamp = False
        builder.font.flavor = "woff2"
        folder.mkdir(parents=True, exist_ok=True)
        target = folder / f"halfopen-{cut.name.lower()}.woff2"
        builder.font.save(target)
        return target


def decompose(char: str) -> tuple[str, str]:
    parts = unicodedata.normalize("NFD", char)
    return parts[0], parts[1]


def notdef() -> pathops.Path:
    outer, inner = box(60, 0, 500, CAP / CONTRAST), box(
        120, 70, 440, CAP / CONTRAST - 70
    )
    path = pathops.op(outer, inner, pathops.PathOp.DIFFERENCE)
    path.simplify(clockwise=True)
    return path


def main() -> None:
    for cut in CUTS:
        writer = FontWriter(cut)
        writer.build()
        writer.save(OUTPUT)


if __name__ == "__main__":
    main()
