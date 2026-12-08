"""Write the dashboard draft as one HTML file from local silver and gold tables."""

import argparse
import json
from pathlib import Path

from dashboard.data import build

TEMPLATE = Path(__file__).parent / "template.html"


def render(data: dict) -> str:
    payload = json.dumps(data).replace("</", "<\\/")
    return TEMPLATE.read_text().replace("__DATA__", payload)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("silver_dir", type=Path)
    parser.add_argument("gold_dir", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(render(build(args.silver_dir, args.gold_dir)))
    print(args.out)


if __name__ == "__main__":
    main()
