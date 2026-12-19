"""Try alternative fresh drafts in joint solves. No line or move is imposed."""

import csv
import sys
import time
from prepare import R, read, write, say, stage, HERE
from expand import TAGS, post, enlarge
from fit_fair import rows, model
from optimize import check, attempt, exchange, record, load, export, Rules
from polish import offers, select


def rivals(g, tag):
    # Read the challengers constructed for this run. There are no
    # previous-recipe books in this input.
    path = R / tag
    raw = [None] + [g.raw[i] for i, _, _ in rows(path / "moves.jsonl")]
    with (path / "swaps.csv").open() as stream:
        ordered = sorted(csv.DictReader(stream), key=lambda x: -float(x["after"]))
    for row in ordered:
        x = read(path / "swaps" / ("%03d.json" % int(row["id"])))
        plan = {raw[int(u)]: m for u, m in x["policy"].items()}
        assert abs(g.score(plan) - x["score"]) < 1e-10
        yield row["line"], plan


def run(name, seconds):
    src = R / (TAGS[name[0]] + "-finish")
    d = R / name
    g = model(d)
    plan = g.readbook(src / "reduced.book.json")
    check(g, plan)
    audit = read(src / "reduced.audit.json")
    assert abs(g.score(plan) - audit["training"]) < 1e-10
    for i, _, ms in rows(src / "moves.jsonl"):
        assert all(g.props[g.raw[i], m][4] == j for j, m, *_ in ms)
    events = [dict(stage="after local solves", value=g.score(plan))]
    deadline = time.monotonic() + seconds
    original = set(plan.items())
    used = original.copy()
    blocks = []
    # Accumulate full sets of moves for substantially different challenger
    # books. Include a final partial group.
    group = set()
    labels = []
    for label, other in rivals(g, TAGS[name[0]]):
        alt = set(other.items()) - plan.items()
        if len(alt - used) < 65:
            continue
        group.update(alt)
        used.update(alt)
        labels.append(label)
        if len(group) >= 1400:
            blocks.append((labels, group))
            labels = []
            group = set()
        if len(blocks) == 12:
            break
    if group:
        blocks.append((labels, group))
    write(d / "rival-groups.json", [names for names, _ in blocks])
    say("rival groups", len(blocks), len(used))
    for idx in range(len(blocks) + 4):
        mark = "round-" + str(idx)
        if (d / (mark + ".json")).is_file():
            plan, events = load(g, d, mark)
            continue
        if deadline - time.monotonic() < 45:
            break
        ranked = offers(g, plan, (8, 11, 6, 10)[idx % 4] * 1e-6)
        extra = (
            (blocks[idx][1] | (original - plan.items())) if idx < len(blocks) else set()
        )
        # At least one complete rival block, then permit marginal and
        # tree changes throughout the rest of the book.
        width = (
            2500 + len(extra)
            if extra
            else (9100, 10600, 12200, 13200)[idx - len(blocks)]
        )
        mask = select(g, plan, [(0, extra)] + ranked, 0, width)
        assert all(m in mask[u] for u, m in extra)
        remaining = deadline - time.monotonic()
        if remaining < 10:
            break
        plan = attempt(
            g,
            mask,
            Rules(),
            plan,
            min(240 if extra else 540, remaining),
            events,
            mark,
            35000,
        )
        plan = exchange(g, plan)
        record(g, d, mark, plan, events)
    assert g.score(plan) + 1e-12 >= audit["training"]
    export(g, d, plan, events)


def challenge(c, seconds):
    src = TAGS[c] + "-finish"
    name = TAGS[c] + "-challenge"
    enlarge(src, name, 0.00002)
    stage(
        "challenge-" + name,
        [sys.executable, "-B", "-u", HERE / "challenge.py", "run", name, seconds],
        1,
        40,
    )
    post(name)
    enlarge(name, name, 2)


if __name__ == "__main__":
    from prepare import init

    init()
    mode, tag, seconds = sys.argv[1:]
    if mode == "run":
        run(tag, int(seconds))
    elif mode == "challenge":
        challenge(tag, int(seconds))
    else:
        raise ValueError(mode)
