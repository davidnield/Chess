# Chess

Source code for building and evaluating a chess opening repertoire under a study budget. The optimizer selects moves on a graph of positions, accounts for transpositions, and compares the value of continuing a line with the expected result after preparation ends.

## Components

| Directory | Purpose |
| --- | --- |
| [rust/explorer_extract](rust/explorer_extract/) | Aggregate normalized Lichess games, index positions and import optional Lichess evaluations |
| [rust/book_builder](rust/book_builder/) | Evaluate moves, enforce engine constraints and allocate a limited move budget |
| [rust/repertoire](rust/repertoire/) | Position keys, indexed storage, graph collection, move selection and replay |
| [rust/repertoire/joint](rust/repertoire/joint/) | Research scripts for joint optimization, constraints, screening and export |
| [python](python/) | Data preparation, scoring functions, graph algorithms and optional model adapters |

## Run the checks

The native tools were tested on Windows x86-64 with the MSVC toolchain. Install Rust with Cargo and use Python 3.11 or newer in a virtual environment. Run the following from the repository root.

```powershell
python -m pip install -r requirements.txt
python python/_test_rating_bands.py
python python/_test_lookahead_floor.py
cargo test --locked --manifest-path rust/book_builder/Cargo.toml --no-default-features --features optimizer
cargo test --locked --workspace --manifest-path rust/repertoire/Cargo.toml
Push-Location rust/explorer_extract
cargo check --locked
Pop-Location
```

For a small joint optimizer test, point `CHESS_FULL_RUN` at a disposable working directory. The scripts create intermediate files there. The Python solver uses SciPy's internal HiGHS interface.

```powershell
$env:CHESS_FULL_RUN = Join-Path $env:TEMP ([guid]::NewGuid().ToString())
python rust/repertoire/joint/full/test_full.py
```

## Using your own data

Start with the [extractor guide](rust/explorer_extract/README.md). See the [Lichess database](https://database.lichess.org/) for available files and the terms for each collection. The builder CLI lists its commands with `cargo run --manifest-path rust/repertoire/Cargo.toml --bin builder -- --help`. Use inputs you have permission to process.

The joint research harness assumes a particular graph schema, month layout and validation thresholds. A full run requires local recipes, keyed stores and precomputed indexes. The public source package includes no ready-to-play book or bundled datasets. Synthetic test positions exercise the algorithms.

| Setting | Local input |
| --- | --- |
| `CHESS_INPUTS` | Directory of recipe files and per-run input manifests |
| `CHESS_CLOCK_BASE` | Time-control partitions |
| `CHESS_CLOCK_INDEX` | Monthly count indexes |
| `CHESS_REPLY_INDEX` | Precomputed reply index partitions |
| `JOINT_RUST_TARGET` | Rust release dependencies used by the research harness |
| `CHESS_PROBES` | Optional JSON mapping of sides to user-supplied analysis paths |

Optional model adapters require their own dependencies and checkpoints. The [Rust license text](rust/explorer_extract/COPYING) accompanies the Cargo packages with GPL declarations. See the extractor guide for parser attribution.

## Keeping local material private

New paths are ignored by default. Keep inputs, reports, credentials, working copies and generated files outside this checkout. Review staged filenames, content, examples and commit messages before publishing. Git continues to track edits to files already under version control.
