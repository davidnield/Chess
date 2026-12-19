"""Fresh opening tests. No book, preselected move or forced starting line is an input."""

import os, sys, chess
from prepare import HERE, R, build, run, write, read, stage, say, init, wait_for
from compile import environment

TAGS = {"w": "w7-8-12", "b": "b5-6-14"}
FLOOR = 0.605


def targets(c):
    """Load optional coverage probes from a local JSON mapping of sides to SAN paths."""
    filename = os.environ.get("CHESS_PROBES")
    items = list(dict.fromkeys(read(filename)[c])) if filename else []
    for line in items:
        b = chess.Board()
        for m in line.split():
            b.push_san(m)
        assert b.turn == (c == "w")
    return items


def tools():
    init()
    build("efficient", True)
    run([R / "efficient_test.exe", "--test-threads=1"], log="efficient-tests.log")
    for tool in ("efficient", "post", "links", "frontier"):
        if not (R / (tool + "-build.log.stats")).exists():
            build(tool)


def search(c):
    name = TAGS[c]
    ab, rel, cap = map(int, name[1:].split("-"))
    tag, path = environment(c, ab, rel)
    wait_for("compile-" + tag + ".log.stats")
    p = R / name
    p.mkdir(exist_ok=True)
    assert read("clock-inputs.json")["through"] == 202611
    assert not read(c + ".json")["force_lines"]
    os.environ.update(REFINE="0", EXPORT="3", MENU_FLOOR=str(FLOOR))
    lines = targets(c)
    if (p / "targets.json").exists():
        assert lines == read(p / "targets.json")
    write(p / "targets.json", lines)
    stage("search-" + name, [R / "efficient.exe", c, cap, p, p / "targets.json"], 3, 56)
    say(name, read(p / "model.json"))


def fit(c):
    name = TAGS[c]
    wait_for("search-" + name + ".log.stats")
    stage("links-" + name, [R / "links.exe", R / name])
    stage(
        "fit-" + name + "-prepare",
        [sys.executable, "-B", "-u", HERE / "fit_fair.py", name, "prepare"],
        1,
        36,
    )
    stage(
        "swaps-" + name,
        [sys.executable, "-B", "-u", HERE / "exchange.py", "draft", name],
        1,
        46,
    )
    if c == "w":
        assert read(R / name / "swaps/winner.json")["after"] > 100 * FLOOR


if __name__ == "__main__":
    assert __debug__
    for c in "wb":
        say("menus", c, len(targets(c)))
    tools()
    if "check" not in sys.argv:
        import concurrent.futures

        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            jobs = []
            for c in sys.argv[1:] or ["w", "b"]:
                search(c)
                jobs.append(pool.submit(fit, c))
            for job in jobs:
                job.result()
