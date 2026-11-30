"""Record the README's GIF: the combined demo dashboard, then a trace opened from it.

Metrics from dagster-prometheus-exporter and traces from this project sit in one Grafana
dashboard. A cursor opens one trace from the table, and the view scrolls down to its spans.

Needs the combined demo running with a few runs in it, and a headless browser:

    docker compose up -d --build
    # launch two or three runs, see examples/README.md ("Combined demo")
    uv run --no-project --with playwright --with pillow python dev/record_combined_gif.py

Playwright needs its browser once: `uvx playwright install chromium`. The cursor is a drawn
overlay, because a headless browser renders none. The output goes to
docs/images/combined-demo.gif.
"""

import io
import pathlib

from PIL import Image
from playwright.sync_api import Locator, Page, sync_playwright

GRAFANA = "http://localhost:3002"
DASHBOARD = f"{GRAFANA}/d/dagster-otel-combined-demo/dagster-otel-combined-demo"
OUT = pathlib.Path(__file__).resolve().parent.parent / "docs" / "images" / "combined-demo.gif"
VIEWPORT = {"width": 1400, "height": 800}
GIF_WIDTH = 900
COLORS = 128

# A cursor and a click ring, drawn in the page and moved by the browser's own mouse events.
CURSOR_JS = """
(() => {
  const make = () => {
    if (document.getElementById('fake-cursor')) return;
    const cursor = document.createElement('div');
    cursor.id = 'fake-cursor';
    cursor.style.cssText = 'position:fixed;left:0;top:0;width:26px;height:26px;'
      + 'z-index:2147483647;pointer-events:none;transform:translate(-100px,-100px)';
    cursor.innerHTML = '<svg width="26" height="26" viewBox="0 0 26 26"><path '
      + 'd="M3 2 L3 20 L8 15.5 L11.5 23 L15 21.5 L11.5 14 L18 14 Z" fill="white" '
      + 'stroke="black" stroke-width="1.6" stroke-linejoin="round"/></svg>';
    document.body.appendChild(cursor);
    window.addEventListener('mousemove', e => {
      cursor.style.transform = 'translate(' + e.clientX + 'px,' + e.clientY + 'px)';
    }, true);
    window.addEventListener('mousedown', e => {
      const ring = document.createElement('div');
      ring.style.cssText = 'position:fixed;z-index:2147483646;pointer-events:none;'
        + 'border:3px solid rgba(80,160,255,.95);border-radius:50%;width:34px;height:34px;'
        + 'left:' + (e.clientX - 17) + 'px;top:' + (e.clientY - 17) + 'px';
      document.body.appendChild(ring);
      setTimeout(() => ring.remove(), 380);
    }, true);
  };
  if (document.body) make(); else document.addEventListener('DOMContentLoaded', make);
})();
"""

frames: list[tuple[bytes, int]] = []  # (PNG, how long to show it in ms)


def shot(page: Page, ms: int) -> None:
    frames.append((page.screenshot(), ms))


def ease(t: float) -> float:
    return t * t * (3 - 2 * t)


def center(locator: Locator) -> tuple[float, float]:
    box = locator.bounding_box()
    assert box is not None, "the element is not on the page"
    return box["x"] + min(box["width"] / 2, 90), box["y"] + box["height"] / 2


def move_to(
    page: Page, here: tuple[float, float], there: tuple[float, float], steps: int
) -> tuple[float, float]:
    for i in range(1, steps + 1):
        t = ease(i / steps)
        page.mouse.move(here[0] + (there[0] - here[0]) * t, here[1] + (there[1] - here[1]) * t)
        shot(page, 55)
    return there


def click(page: Page) -> None:
    page.mouse.down()
    shot(page, 90)
    page.mouse.up()


def scroll_down(page: Page, pixels: int, steps: int) -> None:
    for _ in range(steps):
        page.mouse.wheel(0, pixels / steps)
        page.wait_for_timeout(60)
        shot(page, 70)


def record() -> None:
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport=VIEWPORT)
        page.add_init_script(CURSOR_JS)
        page.goto(f"{DASHBOARD}?from=now-30m&to=now&kiosk", wait_until="networkidle")
        page.wait_for_timeout(3500)

        here = (1250.0, 90.0)
        page.mouse.move(*here)
        shot(page, 1500)  # metrics and the table of traces, side by side

        # The second row: the newest run can still be in flight, and a finished one reads better.
        trace_link = page.locator("a[href*='/explore']").nth(1)
        here = move_to(page, here, center(trace_link), steps=12)
        shot(page, 500)
        click(page)
        page.wait_for_load_state("networkidle")
        page.wait_for_timeout(3500)
        page.mouse.move(*here)  # the page was replaced, so put the cursor back
        shot(page, 1600)  # the trace: its id, duration and span count

        here = move_to(page, here, (900.0, 520.0), steps=6)
        scroll_down(page, 560, steps=8)
        shot(page, 3400)  # the spans: step, assets, checks
        browser.close()


def save() -> None:
    images = []
    for png, _ in frames:
        image = Image.open(io.BytesIO(png)).convert("RGB")
        images.append(image.resize((GIF_WIDTH, round(image.height * GIF_WIDTH / image.width))))
    # One palette for every frame, built from the first, a middle and the last, so colors
    # do not flicker between the dashboard and the trace view.
    samples = [images[0], images[len(images) // 2], images[-1]]
    strip = Image.new("RGB", (samples[0].width, sum(s.height for s in samples)))
    top = 0
    for sample in samples:
        strip.paste(sample, (0, top))
        top += sample.height
    reference = strip.quantize(
        colors=COLORS, method=Image.Quantize.MEDIANCUT, dither=Image.Dither.NONE
    )
    paletted = [image.quantize(palette=reference, dither=Image.Dither.NONE) for image in images]
    OUT.parent.mkdir(parents=True, exist_ok=True)
    paletted[0].save(
        OUT,
        save_all=True,
        append_images=paletted[1:],
        duration=[ms for _, ms in frames],
        loop=0,
        optimize=True,
        disposal=1,
    )
    print(f"{OUT}: {len(frames)} frames, {OUT.stat().st_size // 1024} KB")


if __name__ == "__main__":
    record()
    save()
