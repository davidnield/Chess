"""Export every linked route as legal PGN plus one CSV record per decision."""

import argparse
import csv
import io
import json
import math
from collections import defaultdict
from pathlib import Path

import chess
import chess.pgn


def key(board):
    return board.epd(en_passant="xfen")


def canonical(epd):
    return key(chess.Board(epd))


def load(path):
    return json.loads(path.read_bytes())


def as_dict(book):
    result = {}
    for move in book["moves"]:
        k = canonical(move["epd"])
        assert k not in result
        result[k] = move
    return result


def walkthrough(text):
    board = chess.Board()
    for name in text.split():
        board.push_san(name)
    return board


def render(side, book, replay, control=None):
    moves = as_dict(book)
    old = as_dict(control) if control else {}
    visits = defaultdict(list)
    assert side in ("White", "Black")
    assert replay["summary"]["side"] == side[0].lower()
    assert not replay["blocked"] and replay["summary"]["visited"] == len(moves)
    for r in replay["routes"]:
        k = canonical(r["epd"])
        assert moves[k]["san"].rstrip("+#") == r["move"].rstrip("+#")
        assert (
            moves[k]["n"] == r["games"]
            and abs(moves[k]["cost"] - r["relative"]) < 1e-12
        )
        visits[k].append(r)
    assert set(visits) == set(moves)
    rows = []
    for k, group in visits.items():
        m = moves[k]
        r = min(group, key=lambda x: (-x["frequency"], x["before"]))
        b = walkthrough(r["before"])
        assert key(b) == k and b.turn == (side == "White")
        label = chess.Board().variation_san(b.move_stack)
        former = old.get(k, {}).get("san", "")
        rows.append(
            dict(
                color=side,
                before=label,
                move=m["san"],
                control=former,
                routes=len(group),
                visits_per_100=100 * math.fsum(x["frequency"] for x in group),
                training_mass_per_100=100
                * math.fsum(x["objective_mass"] for x in group),
                online_games=m["n"],
                engine_cp_white=m["cp"],
                engine_score_for_side_pct=100 * m["gate_score"],
                relative_points=100 * m["cost"],
                peak_rolling_points=100 * max(x["rolling"] for x in group),
                epd=k,
            )
        )
    rows.sort(key=lambda x: (-x["visits_per_100"], x["before"]))
    # One game per linked leaf. Keep transposed paths in the PGN.
    game = chess.pgn.Game()
    game.headers["Event"] = side + " repertoire"
    game.headers[side] = "Repertoire"
    game.headers["Black" if side == "White" else "White"] = "Opponent"
    leaves = []
    paths = set()
    for r in replay["routes"]:
        seq = tuple(r["before"].split())
        assert seq not in paths
        paths.add(seq)
    parents = {x[:-2] for x in paths if len(x) >= 2}
    assert parents <= paths
    for r in sorted(replay["routes"], key=lambda x: (-x["frequency"], x["before"])):
        if tuple(r["before"].split()) in parents:
            continue
        b = walkthrough(r["before"])
        b.push_san(r["move"])
        game.headers["Round"] = str(len(leaves) + 1)
        game.headers["PlyCount"] = str(b.ply())
        leaves.append(
            "\n".join(f'[{k} "{v}"]' for k, v in game.headers.items())
            + "\n\n"
            + chess.Board().variation_san(b.move_stack)
            + " *\n\n"
        )
    pgn = "".join(leaves)
    # Round-trip the exported file. Confirm every position, answer and route.
    source = io.StringIO(pgn)
    seen = set()
    count = 0
    while (parsed := chess.pgn.read_game(source)) is not None:
        assert not parsed.errors
        board = parsed.board()
        path = []
        for m in parsed.mainline_moves():
            if board.turn == (side == "White"):
                assert key(board) in moves, "route leaves the book"
                assert board.parse_san(moves[key(board)]["san"]) == m
                seen.add(tuple(path))
            path.append(board.san(m).rstrip("+#"))
            board.push(m)
        assert board.turn != (side == "White")
        count += 1
    assert count == len(leaves) > 0 and seen == {
        tuple(m.rstrip("+#") for m in x) for x in paths
    }
    return rows, pgn


def export(side, book, replay, out, control=None):
    rows, pgn = render(
        side, load(book), load(replay), load(control) if control else None
    )
    out.mkdir(parents=True, exist_ok=True)
    with (out / (side + ".csv")).open("x", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    (out / (side + ".pgn")).write_text(pgn, encoding="utf8")
    return rows


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Export requires assertions.")
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("side", choices=("White", "Black"))
    for name in ("book", "replay", "out", "--control"):
        p.add_argument(name, type=Path)
    export(**vars(p.parse_args()))
