//! Data-returning operations over the gobs database. The CLI formats these;
//! GUI frontends serialize them.

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

use rusqlite::types::Value;
use rusqlite::{Connection, OptionalExtension, Row, params, params_from_iter};

use crate::db::{self, RepoRef, Result};
use crate::model::{
	CommitView, NewTask, Note, ProjectSummary, Repo, RepoDetail, RepoSummary, ScanReport, Sort, StatusCounts, Task,
};
use crate::{git, time};

const MAX_SCAN_DEPTH: usize = 4;

pub fn realpath(p: impl AsRef<Path>) -> PathBuf {
	let p = p.as_ref();
	fs::canonicalize(p).unwrap_or_else(|_| std::env::current_dir().unwrap_or_default().join(p))
}

fn expand_user(p: &str) -> PathBuf {
	match p.strip_prefix('~') {
		Some("") => db::home_dir(),
		Some(rest) if rest.starts_with('/') => db::home_dir().join(&rest[1..]),
		_ => PathBuf::from(p),
	}
}

pub fn text(r: &Row, idx: usize) -> rusqlite::Result<String> {
	Ok(r.get::<_, Option<String>>(idx)?.unwrap_or_default())
}

pub(crate) fn int(r: &Row, idx: usize) -> rusqlite::Result<i64> {
	Ok(r.get::<_, Option<i64>>(idx)?.unwrap_or_default())
}

pub fn remove_stale(db: &Connection) -> Result<Vec<RepoRef>> {
	let stale = db::stale_repos(db)?;
	for r in &stale {
		db.execute("DELETE FROM repositories WHERE id = ?1", [r.id])?;
	}
	Ok(stale)
}

/// Finds repos under `bases` (default: `$GOBS_WORKSPACE` or `~`), stores them, and drops stale ones.
pub fn scan(db: &mut Connection, bases: &[String]) -> Result<ScanReport> {
	let default = std::env::var("GOBS_WORKSPACE").unwrap_or_else(|_| db::home_dir().to_string_lossy().into_owned());
	let bases = if bases.is_empty() { std::slice::from_ref(&default) } else { bases };
	let mut report = ScanReport::default();
	let mut repos = Vec::new();
	for base in bases {
		let base = expand_user(base);
		if !base.is_dir() {
			report.skipped.push(base.display().to_string());
			continue;
		}
		repos.extend(git::find_repos(&base, MAX_SCAN_DEPTH));
	}
	let mut seen = HashSet::new();
	repos.retain(|r| seen.insert(r.clone()));

	// git is the slow part: run it in parallel, then write everything in one transaction.
	let snaps = git::snapshot_all(&repos, db::COMMITS_TO_KEEP);
	let tx = db.transaction()?;
	for snap in snaps.iter().flatten() {
		db::store(&tx, snap)?;
	}
	db::prune_snapshots(&tx)?;
	tx.commit()?;
	report.scanned = repos.iter().map(|r| r.display().to_string()).collect();

	let removed = remove_stale(db)?;
	if !removed.is_empty() {
		db.execute_batch("VACUUM")?;
	}
	report.removed = removed.into_iter().map(|r| (r.name, r.path)).collect();
	Ok(report)
}

/// Re-reads git state for a tracked repo.
pub fn refresh_repo(db: &mut Connection, repo_id: i64) -> Result<bool> {
	let path: Option<String> =
		db.query_row("SELECT path FROM repositories WHERE id = ?1", [repo_id], |r| r.get(0)).optional()?;
	match path {
		Some(p) => Ok(db::update_repo(db, Path::new(&p))?.is_some()),
		None => Ok(false),
	}
}

/// Repos carrying every tag in `tags`, and `project` when given.
pub fn list_repos(db: &Connection, sort: Sort, tags: &[String], project: Option<&str>) -> Result<Vec<RepoSummary>> {
	let mut sql = String::from(
		"SELECT r.id, r.name, r.path, r.description, r.current_branch, r.primary_language,
			s.staged_count, s.modified_count, s.untracked_count, s.ahead, s.behind, s.stash_count,
			s.has_conflicts,
			(SELECT max(date) FROM commits WHERE repo_id = r.id) AS last_commit,
			r.last_edited
		FROM repositories r
		LEFT JOIN status_snapshots s ON s.id = (
			SELECT id FROM status_snapshots WHERE repo_id = r.id
			ORDER BY captured_at DESC LIMIT 1
		)",
	);
	let mut conds = Vec::new();
	let mut params: Vec<Value> = Vec::new();
	if !tags.is_empty() {
		let placeholders = vec!["?"; tags.len()].join(", ");
		conds.push(format!(
			"r.id IN (
				SELECT repo_id FROM tags WHERE tag IN ({placeholders})
				GROUP BY repo_id HAVING COUNT(DISTINCT tag) = ?
			)"
		));
		params.extend(tags.iter().cloned().map(Value::Text));
		params.push(Value::Integer(tags.len() as i64));
	}
	if let Some(p) = project {
		conds.push("r.id IN (SELECT repo_id FROM repo_projects WHERE project = ?)".into());
		params.push(Value::Text(p.into()));
	}
	if !conds.is_empty() {
		sql += &format!(" WHERE {}", conds.join(" AND "));
	}
	let mut rows = db
		.prepare(&sql)?
		.query_map(params_from_iter(params), |r| {
			Ok(RepoSummary {
				id: r.get(0)?,
				name: text(r, 1)?,
				path: text(r, 2)?,
				description: text(r, 3)?,
				branch: text(r, 4)?,
				lang: text(r, 5)?,
				staged: int(r, 6)?,
				modified: int(r, 7)?,
				untracked: int(r, 8)?,
				ahead: int(r, 9)?,
				behind: int(r, 10)?,
				stash: int(r, 11)?,
				conflicts: int(r, 12)? != 0,
				last_commit: text(r, 13)?,
				last_edited: text(r, 14)?,
				tags: Vec::new(),
				projects: Vec::new(),
			})
		})?
		.collect::<rusqlite::Result<Vec<_>>>()?;
	for r in &mut rows {
		r.tags = repo_tags(db, r.id)?;
		r.projects = repo_projects(db, r.id)?;
	}

	match sort {
		Sort::Edit => rows.sort_by(|a, b| b.last_edited.cmp(&a.last_edited)),
		Sort::Commit => rows.sort_by(|a, b| b.last_commit.cmp(&a.last_commit)),
		Sort::Name => rows.sort_by_cached_key(|r| r.name.to_lowercase()),
		Sort::Lang => rows.sort_by_cached_key(|r| r.lang.to_lowercase()),
		Sort::Mod => rows.sort_by_key(|r| std::cmp::Reverse(r.modified)),
	}
	Ok(rows)
}

const REPO_COLUMNS: &str = "id, path, name, description, remote_url, default_branch, current_branch,
	primary_language, total_commits, last_updated";

fn repo_row(r: &Row) -> rusqlite::Result<Repo> {
	Ok(Repo {
		id: r.get(0)?,
		path: text(r, 1)?,
		name: text(r, 2)?,
		description: text(r, 3)?,
		remote_url: text(r, 4)?,
		default_branch: text(r, 5)?,
		current_branch: text(r, 6)?,
		primary_language: text(r, 7)?,
		total_commits: int(r, 8)?,
		last_updated: text(r, 9)?,
	})
}

pub fn get_repo(db: &Connection, id: i64) -> Result<Option<Repo>> {
	Ok(db.query_row(&format!("SELECT {REPO_COLUMNS} FROM repositories WHERE id = ?1"), [id], repo_row).optional()?)
}

/// Resolves by exact name, then real path, then name prefix.
pub fn resolve_repo(db: &Connection, query: &str) -> Result<Option<Repo>> {
	let lookups = [
		("name = ?1", query.to_string()),
		("path = ?1", realpath(query).to_string_lossy().into_owned()),
		("name LIKE ?1", format!("{query}%")),
	];
	for (cond, arg) in lookups {
		let sql = format!("SELECT {REPO_COLUMNS} FROM repositories WHERE {cond}");
		let repo = db.query_row(&sql, [arg], repo_row).optional()?;
		if repo.is_some() {
			return Ok(repo);
		}
	}
	Ok(None)
}

pub fn repo_tags(db: &Connection, repo_id: i64) -> Result<Vec<String>> {
	Ok(db
		.prepare_cached("SELECT tag FROM tags WHERE repo_id = ?1 ORDER BY tag")?
		.query_map([repo_id], |r| r.get(0))?
		.collect::<rusqlite::Result<_>>()?)
}

pub fn repo_projects(db: &Connection, repo_id: i64) -> Result<Vec<String>> {
	Ok(db
		.prepare_cached("SELECT project FROM repo_projects WHERE repo_id = ?1 ORDER BY project")?
		.query_map([repo_id], |r| r.get(0))?
		.collect::<rusqlite::Result<_>>()?)
}

/// Distinct colors that read well on the dark terminal theme; assigned in order.
const PROJECT_PALETTE: [&str; 16] = [
	"#ef9f27", "#5da9e9", "#c678dd", "#56b6c2", "#e5c07b", "#f78c6c", "#ff79c6", "#98c379", "#82aaff", "#f07178",
	"#c3e88d", "#89ddff", "#ffcb6b", "#bd93f9", "#ff9e64", "#7fdbca",
];

fn hsl_hex(h: f64, s: f64, l: f64) -> String {
	let a = s * l.min(1.0 - l);
	let f = |n: f64| {
		let k = (n + h / 30.0) % 12.0;
		let v = l - a * (k - 3.0).min(9.0 - k).clamp(-1.0, 1.0);
		(v * 255.0).round() as u8
	};
	format!("#{:02x}{:02x}{:02x}", f(0.0), f(8.0), f(4.0))
}

/// First palette color not taken; past the palette, golden-angle hues.
fn next_project_color(db: &Connection) -> Result<String> {
	let used: HashSet<String> = db
		.prepare("SELECT color FROM projects")?
		.query_map([], |r| r.get(0))?
		.collect::<rusqlite::Result<_>>()?;
	if let Some(c) = PROJECT_PALETTE.iter().find(|c| !used.contains(**c)) {
		return Ok(c.to_string());
	}
	Ok((0..)
		.map(|i| hsl_hex((i as f64 * 137.508) % 360.0, 0.65, 0.65))
		.find(|c| !used.contains(c))
		.expect("hue space is effectively unbounded"))
}

/// Creates the project with an auto-assigned color if it doesn't exist yet.
pub fn create_project(db: &Connection, name: &str) -> Result<()> {
	if db.query_row("SELECT 1 FROM projects WHERE name = ?1", [name], |_| Ok(())).optional()?.is_none() {
		db.execute("INSERT INTO projects (name, color) VALUES (?1, ?2)", (name, next_project_color(db)?))?;
	}
	Ok(())
}

/// Gives a color to projects that only exist as memberships (created before colors existed).
pub fn backfill_projects(db: &Connection) -> Result<()> {
	let orphans: Vec<String> = db
		.prepare("SELECT DISTINCT project FROM repo_projects WHERE project NOT IN (SELECT name FROM projects) ORDER BY project")?
		.query_map([], |r| r.get(0))?
		.collect::<rusqlite::Result<_>>()?;
	for name in orphans {
		create_project(db, &name)?;
	}
	Ok(())
}

/// Sets a project's color; colors are unique across projects.
pub fn set_project_color(db: &Connection, name: &str, color: &str) -> Result<()> {
	let color = color.to_ascii_lowercase();
	let valid = color.len() == 7 && color.starts_with('#') && color[1..].bytes().all(|b| b.is_ascii_hexdigit());
	if !valid {
		return Err(format!("invalid color {color:?}: expected #rrggbb").into());
	}
	let taken: Option<String> = db
		.query_row("SELECT name FROM projects WHERE color = ?1 AND name != ?2", (&color, name), |r| r.get(0))
		.optional()?;
	if let Some(other) = taken {
		return Err(format!("{color} is already used by @{other}").into());
	}
	if db.execute("UPDATE projects SET color = ?1 WHERE name = ?2", (&color, name))? == 0 {
		return Err(format!("no such project: {name}").into());
	}
	Ok(())
}

/// Removes the project and all its memberships.
pub fn delete_project(db: &Connection, name: &str) -> Result<()> {
	db.execute("DELETE FROM repo_projects WHERE project = ?1", [name])?;
	db.execute("DELETE FROM projects WHERE name = ?1", [name])?;
	Ok(())
}

/// All projects, including ones with no repos yet.
pub fn list_projects(db: &Connection) -> Result<Vec<ProjectSummary>> {
	Ok(db
		.prepare(
			"SELECT p.name, p.color, (SELECT COUNT(*) FROM repo_projects WHERE project = p.name)
			FROM projects p ORDER BY p.name",
		)?
		.query_map([], |r| Ok(ProjectSummary { name: r.get(0)?, color: r.get(1)?, repos: r.get(2)? }))?
		.collect::<rusqlite::Result<_>>()?)
}

pub fn add_project(db: &Connection, repo_id: i64, project: &str) -> Result<()> {
	create_project(db, project)?;
	db.execute("INSERT OR IGNORE INTO repo_projects (repo_id, project) VALUES (?1, ?2)", (repo_id, project))?;
	Ok(())
}

pub fn remove_project(db: &Connection, repo_id: i64, project: &str) -> Result<()> {
	db.execute("DELETE FROM repo_projects WHERE repo_id = ?1 AND project = ?2", (repo_id, project))?;
	Ok(())
}

pub fn repo_detail(db: &Connection, repo: Repo, max_commits: i64) -> Result<RepoDetail> {
	let tags = repo_tags(db, repo.id)?;
	let projects = repo_projects(db, repo.id)?;
	let status = db
		.query_row(
			"SELECT staged_count, modified_count, untracked_count, ahead, behind, stash_count, has_conflicts
			FROM status_snapshots WHERE repo_id = ?1
			ORDER BY captured_at DESC LIMIT 1",
			[repo.id],
			|r| {
				Ok(StatusCounts {
					staged: int(r, 0)?,
					modified: int(r, 1)?,
					untracked: int(r, 2)?,
					ahead: int(r, 3)?,
					behind: int(r, 4)?,
					stashes: int(r, 5)?,
					conflicts: int(r, 6)? != 0,
				})
			},
		)
		.optional()?;
	let commits = db
		.prepare("SELECT hash, author, date, message FROM commits WHERE repo_id = ?1 ORDER BY date DESC LIMIT ?2")?
		.query_map(params![repo.id, max_commits], |r| {
			Ok(CommitView { hash: text(r, 0)?, author: text(r, 1)?, date: text(r, 2)?, message: text(r, 3)? })
		})?
		.collect::<rusqlite::Result<_>>()?;
	Ok(RepoDetail { repo, tags, projects, status, commits })
}

pub fn set_description(db: &Connection, repo_id: i64, desc: &str) -> Result<()> {
	db.execute("UPDATE repositories SET description = ?1 WHERE id = ?2", (desc, repo_id))?;
	Ok(())
}

pub fn add_tag(db: &Connection, repo_id: i64, tag: &str) -> Result<()> {
	db.execute("INSERT OR IGNORE INTO tags (repo_id, tag) VALUES (?1, ?2)", (repo_id, tag))?;
	Ok(())
}

pub fn remove_tag(db: &Connection, repo_id: i64, tag: &str) -> Result<()> {
	db.execute("DELETE FROM tags WHERE repo_id = ?1 AND tag = ?2", (repo_id, tag))?;
	Ok(())
}

const TASK_COLUMNS: &str = "id, repo_id, title, body, status, priority, due, position, created_at, updated_at";

fn task_row(r: &Row) -> rusqlite::Result<Task> {
	let status: String = r.get(4)?;
	Ok(Task {
		id: r.get(0)?,
		repo_id: r.get(1)?,
		title: text(r, 2)?,
		body: text(r, 3)?,
		status: status.parse().map_err(|e: String| {
			rusqlite::Error::FromSqlConversionFailure(4, rusqlite::types::Type::Text, e.into())
		})?,
		priority: int(r, 5)?,
		due: text(r, 6)?,
		position: r.get::<_, Option<f64>>(7)?.unwrap_or_default(),
		created_at: text(r, 8)?,
		updated_at: text(r, 9)?,
	})
}

/// Tasks ordered for a board: by status column, then position. `repo_id` filters to one repo.
pub fn list_tasks(db: &Connection, repo_id: Option<i64>) -> Result<Vec<Task>> {
	let filter = if repo_id.is_some() { "WHERE repo_id = ?1" } else { "WHERE ?1 IS NULL" };
	Ok(db
		.prepare(&format!(
			"SELECT {TASK_COLUMNS} FROM tasks {filter}
			ORDER BY CASE status WHEN 'backlog' THEN 0 WHEN 'todo' THEN 1 WHEN 'doing' THEN 2 ELSE 3 END, position"
		))?
		.query_map([repo_id], task_row)?
		.collect::<rusqlite::Result<_>>()?)
}

pub fn get_task(db: &Connection, id: i64) -> Result<Option<Task>> {
	Ok(db.query_row(&format!("SELECT {TASK_COLUMNS} FROM tasks WHERE id = ?1"), [id], task_row).optional()?)
}

/// Appends the task to the end of its status column.
pub fn create_task(db: &Connection, t: &NewTask) -> Result<Task> {
	let now = time::now_iso();
	db.execute(
		"INSERT INTO tasks (repo_id, title, body, status, priority, due, position, created_at, updated_at)
		VALUES (?1, ?2, ?3, ?4, ?5, ?6,
			(SELECT COALESCE(MAX(position), 0) + 1 FROM tasks WHERE status = ?4), ?7, ?7)",
		params![t.repo_id, t.title, t.body, t.status.as_str(), t.priority, t.due, now],
	)?;
	Ok(get_task(db, db.last_insert_rowid())?.expect("just inserted"))
}

/// Writes all editable fields of `t`; returns the stored task, or `None` if it no longer exists.
pub fn update_task(db: &Connection, t: &Task) -> Result<Option<Task>> {
	db.execute(
		"UPDATE tasks SET repo_id = ?2, title = ?3, body = ?4, status = ?5, priority = ?6, due = ?7,
			position = ?8, updated_at = ?9
		WHERE id = ?1",
		params![t.id, t.repo_id, t.title, t.body, t.status.as_str(), t.priority, t.due, t.position, time::now_iso()],
	)?;
	get_task(db, t.id)
}

pub fn delete_task(db: &Connection, id: i64) -> Result<()> {
	db.execute("DELETE FROM tasks WHERE id = ?1", [id])?;
	Ok(())
}

pub fn list_notes(db: &Connection, repo_id: i64) -> Result<Vec<Note>> {
	Ok(db
		.prepare("SELECT id, repo_id, body, created_at FROM notes WHERE repo_id = ?1 ORDER BY created_at DESC, id DESC")?
		.query_map([repo_id], |r| Ok(Note { id: r.get(0)?, repo_id: r.get(1)?, body: text(r, 2)?, created_at: text(r, 3)? }))?
		.collect::<rusqlite::Result<_>>()?)
}

pub fn add_note(db: &Connection, repo_id: i64, body: &str) -> Result<Note> {
	let now = time::now_iso();
	db.execute("INSERT INTO notes (repo_id, body, created_at) VALUES (?1, ?2, ?3)", params![repo_id, body, now])?;
	Ok(Note { id: db.last_insert_rowid(), repo_id, body: body.to_string(), created_at: now })
}

pub fn delete_note(db: &Connection, id: i64) -> Result<()> {
	db.execute("DELETE FROM notes WHERE id = ?1", [id])?;
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::db::Paths;
	use crate::model::TaskStatus;

	fn mem_db() -> (tempfile::TempDir, Connection) {
		let tmp = tempfile::tempdir().unwrap();
		let paths = Paths::new(tmp.path().join("old"), tmp.path().join("db"));
		let db = db::open(&paths).unwrap();
		db.execute("INSERT INTO repositories (path, name) VALUES ('/x/alpha', 'alpha')", []).unwrap();
		(tmp, db)
	}

	#[test]
	fn task_lifecycle() {
		let (_tmp, db) = mem_db();
		let a = create_task(&db, &NewTask { repo_id: Some(1), title: "a".into(), ..Default::default() }).unwrap();
		let b = create_task(&db, &NewTask { title: "b".into(), ..Default::default() }).unwrap();
		assert_eq!((a.status, a.position, b.position), (TaskStatus::Todo, 1.0, 2.0));
		assert_eq!(list_tasks(&db, Some(1)).unwrap(), std::slice::from_ref(&a));

		let moved = update_task(&db, &Task { status: TaskStatus::Doing, position: 0.5, ..b.clone() }).unwrap().unwrap();
		assert_eq!(moved.status, TaskStatus::Doing);
		let titles: Vec<_> = list_tasks(&db, None).unwrap().into_iter().map(|t| t.title).collect();
		assert_eq!(titles, ["a", "b"]);

		delete_task(&db, a.id).unwrap();
		assert_eq!(get_task(&db, a.id).unwrap(), None);
		assert_eq!(update_task(&db, &a).unwrap(), None);
	}

	#[test]
	fn deleting_repo_unlinks_tasks_and_drops_notes() {
		let (_tmp, db) = mem_db();
		let t = create_task(&db, &NewTask { repo_id: Some(1), title: "t".into(), ..Default::default() }).unwrap();
		add_note(&db, 1, "first").unwrap();
		let n = add_note(&db, 1, "second").unwrap();
		assert_eq!(list_notes(&db, 1).unwrap()[0], n);
		db.execute("DELETE FROM repositories WHERE id = 1", []).unwrap();
		assert_eq!(get_task(&db, t.id).unwrap().unwrap().repo_id, None);
		assert!(list_notes(&db, 1).unwrap().is_empty());
	}

	#[test]
	fn list_repos_includes_tags() {
		let (_tmp, db) = mem_db();
		add_tag(&db, 1, "web").unwrap();
		add_tag(&db, 1, "active").unwrap();
		let repos = list_repos(&db, Sort::Name, &[], None).unwrap();
		assert_eq!(repos[0].tags, ["active", "web"]);
		remove_tag(&db, 1, "web").unwrap();
		set_description(&db, 1, "desc").unwrap();
		let repo = resolve_repo(&db, "alp").unwrap().unwrap();
		assert_eq!(get_repo(&db, repo.id).unwrap().as_ref(), Some(&repo));
		let detail = repo_detail(&db, repo, 10).unwrap();
		assert_eq!((detail.repo.description.as_str(), detail.tags.as_slice()), ("desc", &["active".to_string()][..]));
		assert_eq!(detail.status, None);
	}

	#[test]
	fn projects_label_and_filter_repos() {
		let (_tmp, db) = mem_db();
		db.execute("INSERT INTO repositories (path, name) VALUES ('/x/beta', 'beta')", []).unwrap();
		add_project(&db, 1, "workflow").unwrap();
		add_project(&db, 1, "workflow").unwrap();
		add_project(&db, 2, "workflow").unwrap();
		add_project(&db, 2, "games").unwrap();
		add_tag(&db, 1, "workflow").unwrap();

		let names = |p| list_repos(&db, Sort::Name, &[], p).unwrap().into_iter().map(|r| r.name).collect::<Vec<_>>();
		assert_eq!(names(Some("workflow")), ["alpha", "beta"]);
		assert_eq!(names(Some("games")), ["beta"]);
		assert_eq!(list_repos(&db, Sort::Name, &["workflow".into()], Some("games")).unwrap(), []);
		let counts: Vec<_> = list_projects(&db).unwrap().into_iter().map(|p| (p.name, p.repos)).collect();
		assert_eq!(counts, [("games".to_string(), 1), ("workflow".to_string(), 2)]);
		assert_eq!(repo_detail(&db, get_repo(&db, 2).unwrap().unwrap(), 1).unwrap().projects, ["games", "workflow"]);

		remove_project(&db, 2, "games").unwrap();
		assert_eq!(names(Some("games")), Vec::<String>::new());
		assert_eq!(list_projects(&db).unwrap()[0].repos, 0, "empty projects are kept");
		delete_project(&db, "workflow").unwrap();
		assert_eq!(names(Some("workflow")), Vec::<String>::new());
		assert_eq!(list_projects(&db).unwrap().len(), 1);
	}

	#[test]
	fn backfill_colors_legacy_memberships() {
		let (_tmp, db) = mem_db();
		db.execute("INSERT INTO repo_projects (repo_id, project) VALUES (1, 'legacy')", []).unwrap();
		assert!(list_projects(&db).unwrap().is_empty());
		backfill_projects(&db).unwrap();
		let p = &list_projects(&db).unwrap()[0];
		assert_eq!((p.name.as_str(), p.color.as_str(), p.repos), ("legacy", PROJECT_PALETTE[0], 1));
	}

	#[test]
	fn project_colors_are_unique() {
		let (_tmp, db) = mem_db();
		for i in 0..(PROJECT_PALETTE.len() + 5) {
			create_project(&db, &format!("p{i}")).unwrap();
		}
		create_project(&db, "p0").unwrap();
		let colors: Vec<_> = list_projects(&db).unwrap().into_iter().map(|p| p.color).collect();
		assert_eq!(colors.len(), PROJECT_PALETTE.len() + 5);
		assert_eq!(colors.iter().collect::<HashSet<_>>().len(), colors.len());
		assert!(colors.iter().all(|c| c.len() == 7 && c.starts_with('#')));

		set_project_color(&db, "p0", "#ABCDEF").unwrap();
		assert_eq!(list_projects(&db).unwrap()[0].color, "#abcdef");
		assert!(set_project_color(&db, "p1", "#abcdef").unwrap_err().to_string().contains("@p0"));
		set_project_color(&db, "p0", "#abcdef").unwrap();
		assert!(set_project_color(&db, "p0", "red").is_err());
		assert!(set_project_color(&db, "nope", "#000001").is_err());
	}
}
