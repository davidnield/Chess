"""Create an enlarged sibling and exit menu. Never pass a prior book as a requirement."""

from launch import TAGS, environment
from prepare import R, read, say, stage, wait_for
import sys


def config(c):
    environment(c, *map(int, TAGS[c][1:].split("-")[:2]))


def enlarge(src, name, threshold=0.00008):
    c = name[0]
    config(c)
    p = R / name
    p.mkdir(exist_ok=True)
    wait_for(R / src / "reduced.audit.json")
    label = "enlarge-" if src != name else "arrivals-"
    if src == name:
        p = p / "audit"
        p.mkdir(exist_ok=True)
    stage(label + name, [R / "frontier.exe", c, R / src, p, threshold], 3, 57)
    say(name, read(p / "expansion.json"))
    if src != name:
        stage("links-" + name, [R / "links.exe", p])
        say(read(p / "model.json"))


def post(name):
    config(name[0])
    stage("post-" + name, [R / "post.exe", name[0], name], 2, 40)


if __name__ == "__main__":
    if sys.argv[1] == "post":
        post(sys.argv[2])
    else:
        enlarge(*sys.argv[1:])
