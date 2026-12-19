"""Build a fresh full-population graph with additive August–November 2026 counts."""

import os, sys, shutil, time
from pathlib import Path

HERE = Path(__file__).resolve().parent
J = HERE.parent
if not __debug__:
    raise RuntimeError("This builder depends on assertions. Do not run with -O.")
D = Path(os.environ["CHESS_FULL_RUN"]).resolve()
D.mkdir(parents=True, exist_ok=True)
os.environ.update(
    JOINT_RUN=str(D), RUSTUP_TOOLCHAIN="stable", PYTHONDONTWRITEBYTECODE="1"
)
sys.path.insert(0, str(J))
from task import run, read, write, digest, say, build, save as save

R = D
SOURCE = Path(os.environ.get("CHESS_INPUTS", HERE / "source")).resolve()
RUST = HERE / "rust"


def stage(name, args, nt=3, cap=86, **kwargs):
    log = name + ".log"
    if Path(log + ".stats").exists():
        return
    say("begin", name)
    run(args, nt=nt, cap=cap, log=log, **kwargs)
    say("done", name)


def wait_for(f):
    while not Path(f).is_file():
        if (R / "pause").exists():
            raise InterruptedError()
        time.sleep(10)


def init():
    assert __debug__, "Assertions are mandatory."
    files = {
        file.name: file
        for directory in (RUST, SOURCE)
        for file in directory.iterdir()
        if file.is_file()
    }
    files.update(
        {"direct_hang.rs": J / "direct_hang.rs", "align.rs": J / "clock_split.rs"}
    )
    scripts = {
        str(f.relative_to(J)): digest(f) for d in [HERE, J] for f in d.glob("*.py")
    }
    receipt = dict(files={k: digest(f) for k, f in files.items()}, scripts=scripts)
    if Path("data_inputs.json").exists():
        if read("data_inputs.json") != receipt or any(
            digest(k) != h for k, h in receipt["files"].items()
        ):
            raise ValueError(
                "Changed run inputs. Use a fresh CHESS_FULL_RUN directory."
            )
    else:
        if any(
            x.name != "tmp" or not x.is_dir() or any(x.iterdir()) for x in D.iterdir()
        ):
            raise ValueError("Choose an unused CHESS_FULL_RUN directory.")
        for k, f in files.items():
            shutil.copyfile(f, k)
        write("data_inputs.json", receipt)
    assert [Path(x).name for x in read("remove.json")] == list(
        map(str, range(202608, 202612))
    )
    for m in read("remove.json"):
        for ext in ["idx", "bin", "sub", "map", "json"]:
            assert Path(m + "." + ext).exists()
    assert len(read("patch.json")) == 19
    assert read("w.json")["force_lines"] == read("b.json")["force_lines"] == []


def extract():
    init()
    for c in "wb":
        if not Path("lean-build.log.stats").exists():
            build("lean")
        stage("expand-" + c, [D / "lean.exe", c], 4, 85)
        q = read(c + "-census.json")
        assert q["boards"] == q["boards_cut"] and q["unique_admitted"] > 39_000_000
        say(c, q["boards"], q["unique_admitted"])


def leaves():
    if not Path("leaves-build.log.stats").exists():
        build("leaves")
    stage("leaves", [D / "leaves.exe"], 3, 54)
    assert len(list((D / "leaf").glob("*.bin"))) == 512


def clocks():
    if not Path("align-build.log.stats").exists():
        build("align")
    os.environ.update(CLOCK_BASE=str(D))
    stage("count", [sys.executable, "-B", J / "clock_extract.py", D], 2, 15)
    stage("align", [D / "align.exe", D], 1, 54)
    receipt = {}
    for c in "wb":
        n = read(c + "-census.json")["edges"]
        assert Path(c + ".slow").stat().st_size == 4 * n
        receipt[c] = dict(
            edges=n, graph_sha256=digest(c + ".dat"), clock_sha256=digest(c + ".slow")
        )
    write("clock-inputs.json", dict(through=202611, side=receipt))


def prepare_data():
    extract()
    import concurrent.futures

    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        jobs = [pool.submit(fn) for fn in [clocks, leaves]]
        for job in jobs:
            job.result()
    say("prepared")


if __name__ == "__main__":
    prepare_data()
