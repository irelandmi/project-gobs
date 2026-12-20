# gobs

Track all your git repos in a single SQLite database. Get a bird's-eye view of what's where, what state things are in, and when you last touched each project.

```
$ gobs status
REPO                     DIR          BRANCH   LANG        MOD  UNT  +  -    STASH  LAST COMMIT  LAST EDIT
───────────────────────  ───────────  ───────  ──────────  ───  ───  ─  ───  ─────  ───────────  ─────────
svelte_app               ~/projects   main     TypeScript  0    0    0  0    0      28m ago      36m ago
rust-engine-rts          ~/projects   3d-test  Rust        14   5    0  0    1      7d ago       7d ago
tenx_mode                ~/workspace  main     Python      6    7    0  0    0      88d ago      74d ago
firecracker              ~/workspace  main     Rust        0    0    0  297  0      121d ago     120d ago
```

## Requirements

- macOS
- git 2.35+
- [Rust toolchain](https://rustup.rs) (to build)

SQLite is compiled into the binary, so no system library is needed.

## Install

```sh
cargo install --git https://github.com/irelandmi/project-gobs
```

Or from a local clone:

```sh
git clone https://github.com/irelandmi/project-gobs
cargo install --path project-gobs
```

This installs `gobs` to `~/.cargo/bin`, which must be on your `PATH`.

Upgrading from the Python version? Run `uv tool uninstall gobs` first so the old binary doesn't shadow the new one. The database is shared, so your descriptions and tags carry over.

## Configuration

Set `GOBS_WORKSPACE` to change the default scan directory (defaults to `~`):

```sh
export GOBS_WORKSPACE=~/workspace
```

## Quick start

```sh
# Scan for repos (defaults to ~ or GOBS_WORKSPACE)
gobs scan

# Scan specific directories
gobs scan ~/projects ~/work

# See everything at a glance
gobs status

# Detailed view of a repo
gobs show my-project

# Add a description
gobs describe my-project "REST API for the dashboard"

# Tag repos
gobs tag my-project active
gobs tag my-project --remove active
```

## Commands

| Command | Purpose |
|---|---|
| `gobs scan [paths...]` | Recursively find git repos (up to 4 levels deep), register and update each; auto-removes repos whose path no longer exists |
| `gobs update [path]` | Refresh status/commits for one repo (default: cwd) |
| `gobs status` | Table of all repos with branch, status, and activity |
| `gobs show <repo>` | Detailed view: description, tags, status, recent commits |
| `gobs describe <repo> <text>` | Set project description |
| `gobs tag <repo> <tag>` | Add a tag (`--remove` to delete) |
| `gobs project <repo> <name>` | Add a repo to a project (`--remove` to delete) |
| `gobs projects` | List projects with their color and repo count |
| `gobs export [file]` | Export descriptions, tags and projects to JSON (stdout if no file) |
| `gobs import <file>` | Import descriptions, tags and projects from JSON |
| `gobs gc` | Remove stale repos, prune snapshots, vacuum (`--yes` to skip prompt) |
| `gobs query <sql>` | Run read-only SQL against the database (`SELECT` only) |

Commands that take a `<repo>` argument (`show`, `describe`, `tag`) resolve it by exact name, then by path, then by name prefix — so `gobs show svelte` matches `svelte_app`.

### Sorting

`gobs status` sorts by last file edit (most recent first) by default. Use `--sort` to change:

```sh
gobs status --sort edit     # last file modification (default)
gobs status --sort commit   # last commit date
gobs status --sort name     # alphabetical
gobs status --sort lang     # by language
gobs status --sort mod      # by modified file count
```

Filter by tag:

```sh
gobs status --tag active              # only repos tagged "active"
gobs status --tag active --tag rust   # repos with BOTH tags (AND)
```

Repeating `--tag` narrows the result — a repo must carry every listed tag to appear.

### Projects

Projects are a separate kind of label for grouping repos that make up one piece of work (e.g. `project-gobs` + `personal-workflow`). A repo can belong to several projects.

```sh
gobs project project-gobs workflow
gobs project personal-workflow workflow
gobs projects                        # list projects
gobs status --project workflow       # only repos in the project
```

### Ad-hoc queries

```sh
gobs query "SELECT name, description FROM repositories WHERE primary_language = 'Rust'"
gobs query "SELECT r.name, t.tag FROM repositories r JOIN tags t ON t.repo_id = r.id"
```

## Auto-update with Claude Code

Add a `Stop` hook to `~/.claude/settings.json` to refresh the current repo after every Claude turn:

```json
{
  "hooks": {
    "Stop": [
      {
        "hooks": [
          {
            "type": "command",
            "command": "gobs update --quiet 2>/dev/null",
            "timeout": 10
          }
        ]
      }
    ]
  }
}
```

## Shell alias (optional)

Add to your `~/.zshrc` to scan on shell startup:

```sh
gobs scan --quiet &!
```

## How it works

`gobs` shells out to `git` (no git library) and stores everything it gathers in one local SQLite database:

- **Language detection** prefers manifest files (`Cargo.toml`, `pyproject.toml`, `package.json`, …) and otherwise falls back to counting tracked source-file extensions.
- **Last edit** is the newest mtime among tracked files (via `git ls-files`), ignoring build artifacts and editor cruft.
- **Status** is parsed from `git status --porcelain=v2 --branch`, capturing staged/modified/untracked counts, ahead/behind, conflicts, and stash count.
- `scan` runs git for many repos in parallel (one worker per CPU core) and writes all results in a single transaction.
- Each `update`/`scan` appends a **status snapshot** so history is preserved; snapshots are pruned to the last 30 days (capped at 100 per repo), and commits are kept to the most recent 50 per repo.

## Development

```sh
git clone https://github.com/irelandmi/project-gobs
cd project-gobs

# Run the test suite
cargo test

# Run from source without installing
cargo run -- status
```

| File | Purpose |
|---|---|
| `src/main.rs` | CLI definition (clap) and dispatch |
| `src/commands.rs` | One function per subcommand: calls `api`, formats output |
| `src/lib.rs` | Library entry point, so other crates (e.g. a GUI) can depend on gobs |
| `src/api.rs` | Data-returning operations: repos, tags, scan, tasks, notes |
| `src/model.rs` | Serde view types; the only module built with `default-features = false` (wasm-safe) |
| `src/db.rs` | Schema, migrations, writes and pruning |
| `src/git.rs` | `git` invocation, status parsing, language and last-edit detection |
| `src/time.rs` | ISO-8601 formatting/parsing and relative times |

## Data

The SQLite database is stored at `~/.local/share/gobs/repos.db`. WAL mode is enabled for safe concurrent access. If upgrading from `project-obs`, the database directory is automatically migrated on first run.

Tables:
- **repositories** — one row per repo (path, branch, language, description, etc.)
- **commits** — last 50 commits per repo
- **status_snapshots** — append-only status history, pruned after 30 days
- **tags** — free-form labels per repo
- **projects** — project names and their unique display colors
- **repo_projects** — project membership per repo
- **tasks** — project-management tasks (`backlog`/`todo`/`doing`/`done`), optionally linked to a repo
- **notes** — free-form notes per repo

Access it directly:

```sh
sqlite3 ~/.local/share/gobs/repos.db "SELECT name, current_branch FROM repositories"
```
