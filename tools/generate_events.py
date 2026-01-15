import argparse
import json
from datetime import datetime, timezone
from uuid import uuid4


def build_event(body_size: int) -> dict:
    event_id = str(uuid4())
    doc_id = str(uuid4())
    body = "x" * body_size
    return {
        "event_id": event_id,
        "doc_id": doc_id,
        "url": f"https://example.com/{doc_id}",
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "content_type": "text/plain",
        "body": body,
        "source": "generator",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate document events as JSONL")
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--body-size", type=int, default=1024)
    parser.add_argument("--output", type=str, default="")
    args = parser.parse_args()

    events = [build_event(args.body_size) for _ in range(args.count)]
    lines = "\n".join(json.dumps(event) for event in events)

    if args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            handle.write(lines)
    else:
        print(lines)


if __name__ == "__main__":
    main()
