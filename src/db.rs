use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, params};

use crate::git::{self, Commit, RepoInfo, Snapshot, Status};
use crate::time;

pub type Result<T> = std::result::Result<T, Box<dyn Error>>;

pub const COMMITS_TO_KEEP: i64 = 50;
pub const SNAPSHOT_RETENTION_DAYS: i64 = 30;
pub const SNAPSHOTS_PER_REPO: i64 = 100;
const MAX_FILE_LIST: usize = 100;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS repositories (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	path TEXT UNIQUE NOT NULL,
	name TEXT NOT NULL,
	description TEXT DEFAULT '',
	remote_url TEXT DEFAULT '',
	default_branch TEXT DEFAULT '',
	current_branch TEXT DEFAULT '',
	primary_language TEXT DEFAULT '',
	total_commits INTEGER DEFAULT 0,
	is_shallow INTEGER DEFAULT 0,
	last_edited TEXT DEFAULT '',
	last_updated TEXT,
	created_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS commits (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	repo_id INTEGER NOT NULL REFERENCES repositories(id) ON DELETE CASCADE,
	hash TEXT NOT NULL,
	author TEXT NOT NULL,
	author_email TEXT DEFAULT '',
	date TEXT NOT NULL,
	message TEXT NOT NULL,
	UNIQUE(repo_id, hash)
);

CREATE TABLE IF NOT EXISTS status_snapshots (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	repo_id INTEGER NOT NULL REFERENCES repositories(id) ON DELETE CASCADE,
	captured_at TEXT DEFAULT (datetime('now')),
	branch TEXT DEFAULT '',
	ahead INTEGER DEFAULT 0,
	behind INTEGER DEFAULT 0,
	staged_count INTEGER DEFAULT 0,
	modified_count INTEGER DEFAULT 0,
	untracked_count INTEGER DEFAULT 0,
	staged_files TEXT DEFAULT '[]',
	modified_files TEXT DEFAULT '[]',
	untracked_files TEXT DEFAULT '[]',
	has_conflicts INTEGER DEFAULT 0,
	stash_count INTEGER DEFAULT 0
);

CREATE TABLE IF NOT EXISTS tags (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	repo_id INTEGER NOT NULL REFERENCES repositories(id) ON DELETE CASCADE,
	tag TEXT NOT NULL,
	UNIQUE(repo_id, tag)
);

CREATE TABLE IF NOT EXISTS projects (
	name TEXT PRIMARY KEY,
	color TEXT NOT NULL,
	created_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS repo_projects (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	repo_id INTEGER NOT NULL REFERENCES repositories(id) ON DELETE CASCADE,
	project TEXT NOT NULL,
	UNIQUE(repo_id, project)
);

CREATE TABLE IF NOT EXISTS tasks (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	repo_id INTEGER REFERENCES repositories(id) ON DELETE SET NULL,
	title TEXT NOT NULL,
	body TEXT DEFAULT '',
	status TEXT NOT NULL DEFAULT 'todo' CHECK(status IN ('backlog', 'todo', 'doing', 'done')),
	priority INTEGER DEFAULT 0,
	due TEXT DEFAULT '',
	position REAL DEFAULT 0,
	created_at TEXT DEFAULT (datetime('now')),
	updated_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS notes (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	repo_id INTEGER NOT NULL REFERENCES repositories(id) ON DELETE CASCADE,
	body TEXT NOT NULL,
	created_at TEXT DEFAULT (datetime('now'))
);
";

pub struct Paths {
	pub old_db_dir: PathBuf,
	pub db_dir: PathBuf,
	pub db_path: PathBuf,
}

impl Paths {
	pub fn new(old_db_dir: PathBuf, db_dir: PathBuf) -> Self {
		let db_path = db_dir.join("repos.db");
		Self { old_db_dir, db_dir, db_path }
	}

	pub fn from_home() -> Self {
		let share = home_dir().join(".local/share");
		Self::new(share.join("project-obs"), share.join("gobs"))
	}
}

pub fn home_dir() -> PathBuf {
	std::env::var_os("HOME").map(PathBuf::from).unwrap_or_default()
}

pub fn open(paths: &Paths) -> Result<Connection> {
	if paths.old_db_dir.exists() && !paths.db_dir.exists() {
		fs::rename(&paths.old_db_dir, &paths.db_dir)?;
		eprintln!("migrated database: {} → {}", paths.old_db_dir.display(), paths.db_dir.display());
	}
	fs::create_dir_all(&paths.db_dir)?;
	let db = Connection::open(&paths.db_path)?;
	db.busy_timeout(Duration::from_secs(5))?;
	db.query_row("PRAGMA journal_mode=WAL", [], |_| Ok(()))?;
	db.execute_batch("PRAGMA foreign_keys=ON;")?;
	db.execute_batch(SCHEMA)?;
	crate::api::backfill_projects(&db)?;
	Ok(db)
}

fn upsert_repo(db: &Connection, path: &str, info: &RepoInfo) -> Result<i64> {
	db.execute(
		"INSERT INTO repositories (path, name, remote_url, default_branch, current_branch,
			primary_language, total_commits, is_shallow, last_edited, last_updated)
		VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
		ON CONFLICT(path) DO UPDATE SET
			name=excluded.name, remote_url=excluded.remote_url,
			default_branch=excluded.default_branch, current_branch=excluded.current_branch,
			primary_language=excluded.primary_language, total_commits=excluded.total_commits,
			is_shallow=excluded.is_shallow, last_edited=excluded.last_edited,
			last_updated=excluded.last_updated",
		params![
			path, info.name, info.remote_url, info.default_branch, info.current_branch,
			info.primary_language, info.total_commits, info.is_shallow, info.last_edited, time::now_iso(),
		],
	)?;
	Ok(db.query_row("SELECT id FROM repositories WHERE path = ?1", [path], |r| r.get(0))?)
}

fn insert_commits(db: &Connection, repo_id: i64, commits: &[Commit]) -> Result<()> {
	let mut stmt = db.prepare_cached(
		"INSERT OR IGNORE INTO commits (repo_id, hash, author, author_email, date, message)
		VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
	)?;
	for c in commits {
		stmt.execute(params![repo_id, c.hash, c.author, c.author_email, c.date, c.message])?;
	}
	db.execute(
		"DELETE FROM commits WHERE id NOT IN (
			SELECT id FROM commits WHERE repo_id = ?1
			ORDER BY date DESC LIMIT ?2
		) AND repo_id = ?1",
		params![repo_id, COMMITS_TO_KEEP],
	)?;
	Ok(())
}

/// Escapes non-ASCII as `\uXXXX`, like Python's `json.dumps` default.
pub fn ensure_ascii(json: &str) -> String {
	let mut out = String::with_capacity(json.len());
	for c in json.chars() {
		if c.is_ascii() {
			out.push(c);
		} else {
			for unit in c.encode_utf16(&mut [0; 2]) {
				out += &format!("\\u{unit:04x}");
			}
		}
	}
	out
}

/// JSON array formatted like Python's `json.dumps` (`", "` separators).
fn file_list(files: &[String]) -> String {
	let items: Vec<String> = files[..files.len().min(MAX_FILE_LIST)]
		.iter()
		.map(|f| serde_json::Value::from(f.as_str()).to_string())
		.collect();
	ensure_ascii(&format!("[{}]", items.join(", ")))
}

fn insert_status(db: &Connection, repo_id: i64, s: &Status) -> Result<()> {
	db.execute(
		"INSERT INTO status_snapshots (repo_id, branch, ahead, behind, staged_count,
			modified_count, untracked_count, staged_files, modified_files, untracked_files,
			has_conflicts, stash_count)
		VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
		params![
			repo_id, s.branch, s.ahead, s.behind,
			s.staged.len() as i64, s.modified.len() as i64, s.untracked.len() as i64,
			file_list(&s.staged), file_list(&s.modified), file_list(&s.untracked),
			s.has_conflicts, s.stash_count,
		],
	)?;
	Ok(())
}

pub fn prune_snapshots(db: &Connection) -> Result<()> {
	db.execute(
		"DELETE FROM status_snapshots WHERE captured_at < datetime('now', ?1)",
		[format!("-{SNAPSHOT_RETENTION_DAYS} days")],
	)?;
	db.execute(
		"DELETE FROM status_snapshots WHERE id NOT IN (
			SELECT id FROM (
				SELECT id, ROW_NUMBER() OVER (
					PARTITION BY repo_id ORDER BY captured_at DESC
				) AS rn
				FROM status_snapshots
			) WHERE rn <= ?1
		)",
		[SNAPSHOTS_PER_REPO],
	)?;
	Ok(())
}

pub fn store(db: &Connection, snap: &Snapshot) -> Result<i64> {
	let id = upsert_repo(db, &snap.path.to_string_lossy(), &snap.info)?;
	insert_commits(db, id, &snap.commits)?;
	insert_status(db, id, &snap.status)?;
	Ok(id)
}

pub fn update_repo(db: &mut Connection, repo: &Path) -> Result<Option<i64>> {
	// Gather from git before opening the transaction to keep the write lock short.
	let Some(snap) = git::snapshot(repo, COMMITS_TO_KEEP) else {
		return Ok(None);
	};
	let tx = db.transaction()?;
	let id = store(&tx, &snap)?;
	prune_snapshots(&tx)?;
	tx.commit()?;
	Ok(Some(id))
}

pub struct RepoRef {
	pub id: i64,
	pub path: String,
	pub name: String,
}

/// Tracked repos whose path is no longer a directory.
pub fn stale_repos(db: &Connection) -> Result<Vec<RepoRef>> {
	let mut stmt = db.prepare("SELECT id, path, name FROM repositories")?;
	let rows = stmt
		.query_map([], |r| Ok(RepoRef { id: r.get(0)?, path: r.get(1)?, name: r.get(2)? }))?
		.collect::<rusqlite::Result<Vec<_>>>()?;
	Ok(rows.into_iter().filter(|r| !Path::new(&r.path).is_dir()).collect())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn file_list_matches_python() {
		let files = ["a.rs", "café \"q\".txt", "🦀"].map(String::from);
		assert_eq!(file_list(&files), r#"["a.rs", "caf\u00e9 \"q\".txt", "\ud83e\udd80"]"#);
		assert_eq!(file_list(&[]), "[]");
	}
}
