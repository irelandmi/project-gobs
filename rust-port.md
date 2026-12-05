# Rust port

Branch: `rustport`. The Rust binary replaces the Python CLI (`src/gobs/cli.py`, removed in `709af3b`): same commands and flags, same DB location (`~/.local/share/gobs/repos.db`), same schema, same output.

## Status

- [x] All commands: `scan`, `update` (incl. Claude Code hook JSON on stdin), `status`, `show`, `describe`, `tag`, `export`, `import`, `gc`, `query`
- [x] DB migration from `~/.local/share/project-obs`
- [x] Python test suite ported (`cargo test`), plus unit tests for porcelain parsing, language detection, scan depth and time parsing
- [x] Parity verified against the Python version on a real workspace: identical DB rows (repos, commits, snapshots incl. JSON file lists), `status` under every sort, `show`, `export`, `query`, `gc`
- [x] Remove Python (`src/gobs/`, `tests/`, `pyproject.toml`, `uv.lock`, `.python-version`) and Python install docs
- [ ] Release binaries / Homebrew tap (optional)

## Layout

| File | Python equivalent |
|---|---|
| `src/main.rs` | `main()` / argparse (now clap) |
| `src/commands.rs` | `cmd_*`, `_resolve_repo`, `_print_table`, `_fmt_size` |
| `src/db.rs` | schema, `get_db`, upsert/insert/prune, `update_repo` |
| `src/git.rs` | `git_run`, repo info, status, language, last-edited, `_find_repos` |
| `src/time.rs` | ISO formatting/parsing, `_relative_time` (std only, no chrono) |

Dependencies: `clap`, `rusqlite` (bundled SQLite), `serde_json`.

## Intentional differences

- Snapshot retention compares with `datetime('now', '-30 days')`. Python compared SQLite's `YYYY-MM-DD HH:MM:SS` against an ISO `T` string, which was off on the cutoff day.
- `git ls-files -z` handles paths with spaces/unicode; it is run once per repo instead of twice.
- Porcelain parsing keeps filenames that contain spaces, and uses the new path for renames.
- `update_repo` writes in one transaction after all git calls finish.
- `query` also sets `PRAGMA query_only` and rejects multiple statements.
- git output is decoded lossily, so non-UTF-8 output no longer crashes.
- `--help` text is clap's format rather than argparse's.

## Known issue (inherited from Python)

`gobs update` with no path reads hook JSON from stdin whenever stdin isn't a TTY, so it blocks if stdin is an open pipe that never closes. Pass a path or `</dev/null` in that case.
