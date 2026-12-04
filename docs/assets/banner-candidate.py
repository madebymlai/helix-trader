"""Generates banner-candidate.svg: a zero-filter 3D emerald/cyan double helix on GitHub Dark.

Usage: python3 docs/assets/banner-candidate.py docs/assets/banner-candidate.svg
"""

import math
import sys
from pathlib import Path

W, H = 1200, 300
CY, RADIUS = 150.0, 78.0
PERIOD = 300.0
STEP = 8.0
CAM_D = 520.0
DUR_S = 9
W_MIN, W_MAX = 3.2, 9.6

GH_DARK = "#0d1117"
SUBLINE = "Systematic trading on NautilusTrader, in Rust"

STRANDS = (
    (0.0, "#0b6b56", "#34d399", "#ecfdf5"),
    (math.pi, "#0d5d82", "#22d3ee", "#ecfeff"),
)


def lerp(a: float, b: float, t: float) -> float:
    return a + (b - a) * t


def lerp_hex(c1: str, c2: str, t: float) -> str:
    t = max(0.0, min(1.0, t))
    r1, g1, b1 = int(c1[1:3], 16), int(c1[3:5], 16), int(c1[5:7], 16)
    r2, g2, b2 = int(c2[1:3], 16), int(c2[3:5], 16), int(c2[5:7], 16)
    return f"#{round(lerp(r1, r2, t)):02x}{round(lerp(g1, g2, t)):02x}{round(lerp(b1, b2, t)):02x}"


def proj_point(theta: float) -> tuple[float, float, float]:
    """Perspective-project a point on the horizontal cylinder (z=+1 faces the viewer)."""
    z_norm = math.cos(theta)
    scale = CAM_D / (CAM_D - z_norm * RADIUS)
    return CY + RADIUS * math.sin(theta) * scale, scale, z_norm


def build_svg() -> str:
    x_start = -PERIOD
    x_end = W + PERIOD

    back_items: list[tuple[float, str]] = []
    rung_items: list[str] = []
    glow_paths: list[str] = []
    front_items: list[tuple[float, str]] = []
    spec_paths: list[str] = []

    # Rigidly welded base-pair rungs moving inside the helix transform
    x = x_start
    while x <= x_end + 0.001:
        th1 = 2 * math.pi * x / PERIOD
        th2 = th1 + math.pi
        y1, s1, z1 = proj_point(th1)
        y2, s2, z2 = proj_point(th2)
        sep = abs(y2 - y1)
        if sep > 14.0:
            ym = 0.5 * (y1 + y2)
            sep_fade = min(1.0, (sep - 14.0) / 34.0)
            t1, t2 = 0.5 * (z1 + 1.0), 0.5 * (z2 + 1.0)
            c1 = lerp_hex(GH_DARK, STRANDS[0][2], (0.14 + 0.42 * t1) * sep_fade)
            c2 = lerp_hex(GH_DARK, STRANDS[1][2], (0.14 + 0.42 * t2) * sep_fade)
            w = lerp(1.4, 2.4, 0.5 * (t1 + t2)) * 0.5 * (s1 + s2)
            rung_items.append(
                f'<line x1="{x:.1f}" y1="{y1:.1f}" x2="{x:.1f}" y2="{ym:.1f}" '
                f'stroke="{c1}" stroke-width="{w:.2f}" stroke-linecap="round"/>'
                f'<line x1="{x:.1f}" y1="{ym:.1f}" x2="{x:.1f}" y2="{y2:.1f}" '
                f'stroke="{c2}" stroke-width="{w:.2f}" stroke-linecap="round"/>'
            )
        x += 25.0

    # Continuous opacity=1 RGB-blended strand segments (no round-cap beading or turn seams)
    n = int((x_end - x_start) / STEP)
    for phase, c_mid, c_front, c_spec in STRANDS:
        for i in range(n):
            x1 = x_start + i * STEP
            x2 = x1 + STEP
            xm = 0.5 * (x1 + x2)
            a1 = 2 * math.pi * x1 / PERIOD + phase
            a2 = 2 * math.pi * x2 / PERIOD + phase
            am = 2 * math.pi * xm / PERIOD + phase

            y1, _, _ = proj_point(a1)
            y2, _, _ = proj_point(a2)
            _, sm, z = proj_point(am)

            t = 0.5 * (z + 1.0)
            c_far = lerp_hex(GH_DARK, c_mid, 0.28)
            if t < 0.5:
                col = lerp_hex(c_far, c_mid, (t * 2.0) ** 1.15)
            else:
                col = lerp_hex(c_mid, c_front, ((t - 0.5) * 2.0) ** 0.9)

            w = lerp(W_MIN, W_MAX, t ** 1.2) * sm
            seg = (
                f'<line x1="{x1:.1f}" y1="{y1:.1f}" x2="{x2:.1f}" y2="{y2:.1f}" '
                f'stroke="{col}" stroke-width="{w:.2f}" stroke-linecap="round"/>'
            )
            (front_items if z >= 0 else back_items).append((z, seg))

        # Pre-layered vector glow paths (avoids per-frame feGaussianBlur) and true-normal specular rims
        k_min = math.floor(x_start / PERIOD + phase / (2 * math.pi)) - 1
        k_max = math.ceil(x_end / PERIOD + phase / (2 * math.pi)) + 1
        arc_half = 1.06
        spec_half = 1.05
        eps = 0.01
        for k in range(k_min, k_max + 1):
            th_center = 2 * math.pi * k
            gpts = []
            for j in range(19):
                th = th_center - arc_half + 2 * arc_half * (j / 18.0)
                gx = (th - phase) * PERIOD / (2 * math.pi)
                gy, _, _ = proj_point(th)
                gpts.append(f'{"M" if j == 0 else "L"}{gx:.1f},{gy:.1f}')
            gd = " ".join(gpts)
            glow_paths.append(
                f'<path d="{gd}" fill="none" stroke="{c_front}" stroke-width="22" stroke-opacity="0.07" stroke-linecap="round"/>'
                f'<path d="{gd}" fill="none" stroke="{c_front}" stroke-width="14" stroke-opacity="0.14" stroke-linecap="round"/>'
            )

            spts = []
            for j in range(19):
                th = th_center - spec_half + 2 * spec_half * (j / 18.0)
                sx = (th - phase) * PERIOD / (2 * math.pi)
                sy, sm, z = proj_point(th)
                y_p, _, _ = proj_point(th + eps)
                y_m, _, _ = proj_point(th - eps)
                dx = PERIOD / (2 * math.pi)
                dy = (y_p - y_m) / (2 * eps)
                mag = math.hypot(dx, dy)
                nx, ny = dy / mag, -dx / mag
                t = 0.5 * (z + 1.0)
                w = lerp(W_MIN, W_MAX, t ** 1.2) * sm
                off = 0.16 * w
                spts.append(f'{"M" if j == 0 else "L"}{sx + nx * off:.1f},{sy + ny * off:.1f}')
            spec_paths.append(
                f'<path d="{" ".join(spts)}" fill="none" stroke="{c_spec}" stroke-width="1.4" stroke-opacity="0.55" stroke-linecap="round"/>'
            )

    back_items.sort(key=lambda p: p[0])
    front_items.sort(key=lambda p: p[0])
    dna_svg = (
        "".join(s for _, s in back_items)
        + "".join(rung_items)
        + "".join(glow_paths)
        + "".join(s for _, s in front_items)
        + "".join(spec_paths)
    )

    return f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" aria-label="Helix Trader">
  <title>Helix Trader</title>
  <defs>
    <linearGradient id="bc-band" x1="0" x2="1">
      <stop offset="0%" stop-color="#fff" stop-opacity="0"/>
      <stop offset="9%" stop-color="#fff" stop-opacity="1"/>
      <stop offset="28%" stop-color="#fff" stop-opacity="0.90"/>
      <stop offset="40%" stop-color="#fff" stop-opacity="0.14"/>
      <stop offset="60%" stop-color="#fff" stop-opacity="0.14"/>
      <stop offset="72%" stop-color="#fff" stop-opacity="0.90"/>
      <stop offset="91%" stop-color="#fff" stop-opacity="1"/>
      <stop offset="100%" stop-color="#fff" stop-opacity="0"/>
    </linearGradient>
    <linearGradient id="bc-word" x1="0" x2="1">
      <stop offset="0%" stop-color="#34d399"/>
      <stop offset="100%" stop-color="#22d3ee"/>
    </linearGradient>
    <mask id="bc-mask"><rect width="{W}" height="{H}" fill="url(#bc-band)"/></mask>
    <clipPath id="bc-card"><rect width="{W}" height="{H}" rx="15"/></clipPath>
  </defs>
  <g clip-path="url(#bc-card)">
    <rect width="{W}" height="{H}" fill="{GH_DARK}"/>
    <g mask="url(#bc-mask)">
      <g>
        {dna_svg}
        <animateTransform attributeName="transform" type="translate" from="0 0" to="-{PERIOD:.0f} 0" dur="{DUR_S}s" repeatCount="indefinite"/>
      </g>
    </g>
    <text x="{W // 2}" y="158" text-anchor="middle" font-family="ui-sans-serif, system-ui, -apple-system, 'Segoe UI', Inter, Helvetica, Arial, sans-serif" font-size="66" font-weight="700" letter-spacing="7" fill="#e6edf3">HELIX<tspan dx="24" fill="url(#bc-word)" font-weight="300">TRADER</tspan></text>
    <text x="{W // 2}" y="196" text-anchor="middle" font-family="ui-monospace, SFMono-Regular, Menlo, Consolas, monospace" font-size="15.5" fill="#8b949e" letter-spacing="0.9">{SUBLINE}</text>
  </g>
</svg>
'''


def main() -> None:
    out_path = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("docs/assets/banner-candidate.svg")
    out_path.write_text(build_svg(), encoding="utf-8")


if __name__ == "__main__":
    main()
