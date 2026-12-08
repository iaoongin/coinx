"""Generate the raster brand icons used by the PWA from the source SVG."""

from __future__ import annotations

import argparse
import struct
from pathlib import Path
from typing import Iterable

try:
    import cairosvg
except ImportError as exc:
    raise SystemExit(
        "Missing cairosvg. Install development dependencies with "
        "pip install -r requirements-dev.txt."
    ) from exc


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SOURCE = PROJECT_ROOT / "src/coinx/web/static/brand/coinx-mark.svg"
DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "src/coinx/web/static/brand"
DEFAULT_SIZES = (180, 192, 512)
PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"


def validate_png(path: Path, expected_size: int) -> None:
    """Check the PNG signature and the dimensions in its IHDR chunk."""
    with path.open("rb") as image_file:
        if image_file.read(len(PNG_SIGNATURE)) != PNG_SIGNATURE:
            raise ValueError(f"{path} is not a PNG file")

        chunk_length = struct.unpack(">I", image_file.read(4))[0]
        chunk_type = image_file.read(4)
        if chunk_type != b"IHDR" or chunk_length < 8:
            raise ValueError(f"{path} has no valid PNG IHDR chunk")

        width, height = struct.unpack(">II", image_file.read(8))
        if (width, height) != (expected_size, expected_size):
            raise ValueError(
                f"{path} is {width}x{height}; expected {expected_size}x{expected_size}"
            )


def build_icons(source: Path, output_dir: Path, sizes: Iterable[int]) -> None:
    """Render one square PNG for each requested size."""
    if not source.is_file():
        raise FileNotFoundError(f"SVG source not found: {source}")

    output_dir.mkdir(parents=True, exist_ok=True)
    for size in sizes:
        if size <= 0:
            raise ValueError(f"Icon size must be positive: {size}")

        target = output_dir / f"coinx-icon-{size}.png"
        cairosvg.svg2png(
            url=str(source),
            write_to=str(target),
            output_width=size,
            output_height=size,
        )
        validate_png(target, size)
        print(f"Generated {target} ({size}x{size})")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate CoinX PWA PNG icons from coinx-mark.svg."
    )
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument(
        "--sizes",
        type=int,
        nargs="+",
        default=DEFAULT_SIZES,
        metavar="SIZE",
        help="Square icon sizes to generate (default: 180 192 512).",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    build_icons(args.source, args.output_dir, args.sizes)
