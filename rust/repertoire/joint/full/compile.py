"""Compile the recursive decision graph for the two frozen recipes."""

import os, shutil
from prepare import R, build, digest, read, run, stage, say, init, wait_for


def environment(c, ab, rel):
    tag = f"{c}{ab}-{rel}"
    path = R / tag
    path.mkdir(exist_ok=True)
    os.environ.update(
        INPUT_GRAPH=str(R),
        PRIOR_ID=str(path),
        BOOKING_FLOOR="10",
        JOINT_CLOCKS=str(R),
        JOINT_DIRECT_HANG="selective",
        JOINT_CLOCK_TARGET="half",
        JOINT_EXIT_MODE="gated",
        ABS=str(ab),
        REL=str(rel),
    )
    return tag, path


def graph(c, ab, rel):
    tag, p = environment(c, ab, rel)
    meta = read("clock-inputs.json")["side"][c]
    assert (
        digest(c + ".dat") == meta["graph_sha256"]
        and digest(c + ".slow") == meta["clock_sha256"]
    )
    os.environ.update(
        JOINT_VERIFIED_GRAPH=meta["graph_sha256"],
        JOINT_VERIFIED_CLOCKS=meta["clock_sha256"],
    )
    stage("compile-" + tag, [R / "prepare.exe", c], 2, 78)
    q = read(p / (c + "-clean-compact.json"))
    assert q["active"] > 10**7 and q["abs"] == ab / 100 and q["rel"] == rel / 100
    shutil.copy(c + "-screened.json", p)
    say("ready", tag, q)


def compile_graphs():
    init()
    build("prepare", True)
    run([R / "prepare_test.exe", "--test-threads=1"], log="compiler-tests.log")
    build("prepare")
    wait_for("leaves.log.stats")
    wait_for("clock-inputs.json")
    graph("w", 7, 8)
    graph("b", 5, 6)


if __name__ == "__main__":
    compile_graphs()
