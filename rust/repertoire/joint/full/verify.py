"""Check a final book and optional external controls without feeding either into search."""

from pathlib import Path
import argparse
from prepare import R, build, read, stage, say, init, digest
from expand import TAGS, config


def verify(c, controls=None, depth=5, suffix="-plus"):
    tag = TAGS[c]
    d = R / (tag + suffix)
    config(c)
    audit = read(d / "reduced.audit.json")
    f = d / "reduced.book.json"
    assert (
        digest(f) == audit["sha"] and not audit["required"] and not audit["exclusions"]
    )
    assert len(read(f)["moves"]) == 2000 and 3 <= depth <= 15
    pairs = [(f, "final")]
    if controls:
        pairs.append(
            (
                controls / ("White.book.json" if c == "w" else "Black.book.json"),
                "control",
            )
        )
    prev = {}
    for k in sorted({3, depth}):
        args = [R / "replay.exe", c, tag.split("-")[-1], k]
        for book, label in pairs:
            # Use the book hash to avoid a stale comparison when controls change.
            path = d / f"{label}-{digest(book)}-{k}.json"
            args.extend((book, path))
        stage(
            "verify-"
            + d.name
            + "-"
            + str(k)
            + "-"
            + "-".join(digest(b)[:16] for b, _ in pairs),
            args,
            2,
            40,
        )
        for (_, label), path in zip(pairs, args[5::2], strict=True):
            obj = read(path)
            s = obj["summary"]
            lo, hi = s["score"]
            assert s["depth"] == k and s["side"] == c and lo <= hi + 1e-10
            assert s["traversals"] == len(obj["routes"]) and s["blocked_routes"] == len(
                obj["blocked"]
            )
            if label == "final":
                assert s["booked"] == s["visited"] == 2000 and not obj["blocked"]
                assert s["peak"] <= audit["peak"] + 1e-12
                if k == 3:
                    assert (
                        abs(lo - audit["training"]) < 1e-10
                        and abs(hi - audit["training_high"]) < 1e-10
                    )
            if label in prev:
                l, h = prev[label]
                assert lo >= l - 1e-10 and hi <= h + 1e-10
            prev[label] = (lo, hi)
            say(label, s)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--controls", type=Path)
    parser.add_argument("--depth", type=int, default=5)
    parser.add_argument(
        "--suffix", choices=("plus", "finish", "challenge"), default="plus"
    )
    opt = parser.parse_args()
    init()
    build("replay")
    for c in "wb":
        verify(c, opt.controls, opt.depth, "-" + opt.suffix)
