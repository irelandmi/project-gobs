use std::fs;
use std::io::{self, Write};
use std::path::Path;

use gobs::api::{self, text};
use gobs::db::{self, Paths, Result};
use gobs::model::{Repo, Sort};
use gobs::{git, time};
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OptionalExtension};
use serde_json::json;

pub use gobs::api::realpath;

pub fn scan(paths: &Paths, out: &mut impl Write, bases: &[String], quiet: bool) -> Result<()> {
	let mut db = db::open(paths)?;
	let report = api::scan(&mut db, bases)?;
	for base in &report.skipped {
		writeln!(out, "skip: {base} (not a directory)")?;
	}
	if !quiet {
		for repo in &report.scanned {
			writeln!(out, "  {repo}")?;
		}
		for (name, path) in &report.removed {
			writeln!(out, "  removed: {name} ({path})")?;
		}
		if !report.removed.is_empty() {
			writeln!(out, "removed {} stale repos", report.removed.len())?;
		}
		writeln!(out, "scanned {} repositories", report.scanned.len())?;
	}
	Ok(())
}

pub fn update(paths: &Paths, out: &mut impl Write, path: &Path, quiet: bool) -> Result<()> {
	let Some(root) = git::find_root(path) else {
		if !quiet {
			writeln!(out, "not a git repo: {}", path.display())?;
		}
		return Ok(());
	};
	let root = realpath(root);
	let mut db = db::open(paths)?;
	if db::update_repo(&mut db, &root)?.is_some() && !quiet {
		writeln!(out, "updated: {}", root.display())?;
	}
	Ok(())
}

pub fn status(paths: &Paths, out: &mut impl Write, sort: Sort, tags: &[String], project: Option<&str>) -> Result<()> {
	let db = db::open(paths)?;
	let rows = api::list_repos(&db, sort, tags, project)?;
	if rows.is_empty() {
		writeln!(out, "no repositories tracked yet — run: gobs scan")?;
		return Ok(());
	}

	let when = |s: &str| if s.is_empty() { "never".to_string() } else { time::relative(s) };
	let headers = ["REPO", "DIR", "BRANCH", "LANG", "MOD", "UNT", "+", "-", "STASH", "LAST COMMIT", "LAST EDIT"];
	let table: Vec<Vec<String>> = rows
		.iter()
		.map(|r| {
			let dir = Path::new(&r.path)
				.parent()
				.and_then(Path::file_name)
				.map(|n| n.to_string_lossy().into_owned())
				.unwrap_or_default();
			vec![
				r.name.clone(),
				dir,
				r.branch.clone(),
				r.lang.clone(),
				r.modified.to_string(),
				r.untracked.to_string(),
				r.ahead.to_string(),
				r.behind.to_string(),
				r.stash.to_string(),
				when(&r.last_commit),
				when(&r.last_edited),
			]
		})
		.collect();
	print_table(out, &headers.map(String::from), &table)?;
	Ok(())
}

fn require_repo(db: &Connection, out: &mut impl Write, query: &str) -> Result<Option<Repo>> {
	let repo = api::resolve_repo(db, query)?;
	if repo.is_none() {
		writeln!(out, "repo not found: {query}")?;
	}
	Ok(repo)
}

fn truncate(s: &str, n: usize) -> String {
	s.chars().take(n).collect()
}

pub fn show(paths: &Paths, out: &mut impl Write, query: &str) -> Result<()> {
	let db = db::open(paths)?;
	let Some(repo) = require_repo(&db, out, query)? else { return Ok(()) };
	let detail = api::repo_detail(&db, repo, 10)?;
	let repo = &detail.repo;

	writeln!(out, "  {}", repo.name)?;
	writeln!(out, "  path: {}", repo.path)?;
	if !repo.description.is_empty() {
		writeln!(out, "  desc: {}", repo.description)?;
	}
	if !repo.remote_url.is_empty() {
		writeln!(out, "  remote: {}", repo.remote_url)?;
	}
	writeln!(out, "  branch: {} (default: {})", repo.current_branch, repo.default_branch)?;
	let lang = if repo.primary_language.is_empty() { "unknown" } else { &repo.primary_language };
	writeln!(out, "  language: {lang}")?;
	writeln!(out, "  commits: {}", repo.total_commits)?;
	if !detail.tags.is_empty() {
		writeln!(out, "  tags: {}", detail.tags.join(", "))?;
	}
	if !detail.projects.is_empty() {
		writeln!(out, "  projects: {}", detail.projects.join(", "))?;
	}
	if !repo.last_updated.is_empty() {
		writeln!(out, "  updated: {}", time::relative(&repo.last_updated))?;
	}

	if let Some(s) = &detail.status {
		let parts: Vec<String> = [
			(s.staged, format!("{} staged", s.staged)),
			(s.modified, format!("{} modified", s.modified)),
			(s.untracked, format!("{} untracked", s.untracked)),
			(s.ahead, format!("+{} ahead", s.ahead)),
			(s.behind, format!("-{} behind", s.behind)),
			(s.stashes, format!("{} stashes", s.stashes)),
			(s.conflicts as i64, "CONFLICTS".to_string()),
		]
		.into_iter()
		.filter(|(n, _)| *n != 0)
		.map(|(_, s)| s)
		.collect();
		writeln!(out, "\n  status:")?;
		writeln!(out, "    {}", if parts.is_empty() { "clean".to_string() } else { parts.join(", ") })?;
	}

	if !detail.commits.is_empty() {
		writeln!(out, "\n  recent commits:")?;
		for c in &detail.commits {
			writeln!(out, "    {} {} {}", truncate(&c.hash, 7), truncate(&c.date, 10), truncate(&c.message, 60))?;
		}
	}
	Ok(())
}

pub fn describe(paths: &Paths, out: &mut impl Write, query: &str, desc: &str) -> Result<()> {
	let db = db::open(paths)?;
	let Some(repo) = require_repo(&db, out, query)? else { return Ok(()) };
	api::set_description(&db, repo.id, desc)?;
	writeln!(out, "description set for {}", repo.name)?;
	Ok(())
}

pub fn tag(paths: &Paths, out: &mut impl Write, query: &str, tag: &str, remove: bool) -> Result<()> {
	let db = db::open(paths)?;
	let Some(repo) = require_repo(&db, out, query)? else { return Ok(()) };
	if remove {
		api::remove_tag(&db, repo.id, tag)?;
		writeln!(out, "removed tag '{tag}' from {}", repo.name)?;
	} else {
		api::add_tag(&db, repo.id, tag)?;
		writeln!(out, "tagged {} with '{tag}'", repo.name)?;
	}
	Ok(())
}

pub fn project(paths: &Paths, out: &mut impl Write, query: &str, project: &str, remove: bool) -> Result<()> {
	let db = db::open(paths)?;
	let Some(repo) = require_repo(&db, out, query)? else { return Ok(()) };
	if remove {
		api::remove_project(&db, repo.id, project)?;
		writeln!(out, "removed {} from project '{project}'", repo.name)?;
	} else {
		api::add_project(&db, repo.id, project)?;
		writeln!(out, "added {} to project '{project}'", repo.name)?;
	}
	Ok(())
}

pub fn projects(paths: &Paths, out: &mut impl Write) -> Result<()> {
	let db = db::open(paths)?;
	let projects = api::list_projects(&db)?;
	if projects.is_empty() {
		writeln!(out, "no projects yet — run: gobs project <repo> <name>")?;
		return Ok(());
	}
	let rows: Vec<Vec<String>> = projects.into_iter().map(|p| vec![p.name, p.color, p.repos.to_string()]).collect();
	print_table(out, &["PROJECT".into(), "COLOR".into(), "REPOS".into()], &rows)?;
	Ok(())
}

pub fn export(paths: &Paths, out: &mut impl Write, file: Option<&Path>) -> Result<()> {
	let db = db::open(paths)?;
	let rows: Vec<(i64, String, String, String)> = db
		.prepare("SELECT id, path, name, description FROM repositories")?
		.query_map([], |r| Ok((r.get(0)?, text(r, 1)?, text(r, 2)?, text(r, 3)?)))?
		.collect::<rusqlite::Result<_>>()?;
	let mut repos = Vec::new();
	for (id, path, name, description) in rows {
		let tags = api::repo_tags(&db, id)?;
		let projects = api::repo_projects(&db, id)?;
		if description.is_empty() && tags.is_empty() && projects.is_empty() {
			continue;
		}
		repos.push(json!({ "path": path, "name": name, "description": description, "tags": tags, "projects": projects }));
	}
	let projects: Vec<_> =
		api::list_projects(&db)?.into_iter().map(|p| json!({ "name": p.name, "color": p.color })).collect();
	let data = json!({ "version": 1, "exported_at": time::now_iso(), "repositories": repos, "projects": projects });
	let output = db::ensure_ascii(&serde_json::to_string_pretty(&data)?) + "\n";
	match file {
		Some(f) => {
			fs::write(f, output)?;
			writeln!(out, "exported {} repositories to {}", repos.len(), f.display())?;
		}
		None => out.write_all(output.as_bytes())?,
	}
	Ok(())
}

pub fn import(paths: &Paths, out: &mut impl Write, file: &Path) -> Result<()> {
	let data: serde_json::Value = serde_json::from_str(&fs::read_to_string(file)?)?;
	if data["version"] != 1 {
		writeln!(out, "error: unsupported export version: {}", data["version"])?;
		return Ok(());
	}
	let mut db = db::open(paths)?;
	let tx = db.transaction()?;
	// Projects first so exported colors win over auto-assignment; a clashing color keeps the auto one.
	for p in data["projects"].as_array().into_iter().flatten() {
		let Some(name) = p["name"].as_str() else { continue };
		api::create_project(&tx, name)?;
		if let Some(color) = p["color"].as_str() {
			let _ = api::set_project_color(&tx, name, color);
		}
	}
	let (mut imported, mut skipped) = (0, 0);
	let entries = data["repositories"].as_array().map(Vec::as_slice).unwrap_or_default();
	for entry in entries {
		let field = |k: &str| entry[k].as_str().unwrap_or_default();
		let find = |col: &str, val: &str| -> rusqlite::Result<Option<i64>> {
			tx.query_row(&format!("SELECT id FROM repositories WHERE {col} = ?1"), [val], |r| r.get(0))
				.optional()
		};
		let Some(id) = find("path", field("path"))?.or(find("name", field("name"))?) else {
			skipped += 1;
			continue;
		};
		if !field("description").is_empty() {
			tx.execute("UPDATE repositories SET description = ?1 WHERE id = ?2", (field("description"), id))?;
		}
		for tag in entry["tags"].as_array().into_iter().flatten().filter_map(|t| t.as_str()) {
			api::add_tag(&tx, id, tag)?;
		}
		for project in entry["projects"].as_array().into_iter().flatten().filter_map(|p| p.as_str()) {
			api::add_project(&tx, id, project)?;
		}
		imported += 1;
	}
	tx.commit()?;
	writeln!(out, "imported {imported} repositories, skipped {skipped} unmatched")?;
	Ok(())
}

pub fn gc(paths: &Paths, out: &mut impl Write, yes: bool) -> Result<()> {
	let db = db::open(paths)?;
	let stale = db::stale_repos(&db)?;
	if !stale.is_empty() && !yes {
		writeln!(out, "stale repositories (path no longer exists):")?;
		for r in &stale {
			writeln!(out, "  {} ({})", r.name, r.path)?;
		}
		write!(out, "\nremove {} stale repos? [y/N] ", stale.len())?;
		out.flush()?;
		let mut answer = String::new();
		io::stdin().read_line(&mut answer)?;
		if answer.trim().to_lowercase() != "y" {
			writeln!(out, "aborted")?;
			return Ok(());
		}
	}
	let size_before = fs::metadata(&paths.db_path)?.len();
	let removed = api::remove_stale(&db)?;
	for r in &removed {
		writeln!(out, "  removed: {} ({})", r.name, r.path)?;
	}
	let removed = removed.len();
	db::prune_snapshots(&db)?;
	db.execute_batch("VACUUM")?;
	drop(db);
	let size_after = fs::metadata(&paths.db_path)?.len();
	writeln!(out, "removed {removed} stale repos")?;
	writeln!(out, "db size: {} → {}", fmt_size(size_before), fmt_size(size_after))?;
	Ok(())
}

fn fmt_size(n: u64) -> String {
	let mut n = n as f64;
	for unit in ["B", "KB", "MB", "GB"] {
		if n < 1024.0 {
			return if unit == "B" { format!("{n:.0} {unit}") } else { format!("{n:.1} {unit}") };
		}
		n /= 1024.0;
	}
	format!("{n:.1} TB")
}

fn fmt_value(v: ValueRef) -> String {
	match v {
		ValueRef::Null => String::new(),
		ValueRef::Integer(i) => i.to_string(),
		ValueRef::Real(f) if f.is_finite() && f.fract() == 0.0 => format!("{f:.1}"),
		ValueRef::Real(f) => f.to_string(),
		ValueRef::Text(t) | ValueRef::Blob(t) => String::from_utf8_lossy(t).into_owned(),
	}
}

pub fn query(paths: &Paths, out: &mut impl Write, sql: &str) -> Result<()> {
	let sql = sql.trim();
	if !sql.to_uppercase().starts_with("SELECT") {
		writeln!(out, "error: only SELECT queries are allowed")?;
		return Ok(());
	}
	let db = db::open(paths)?;
	db.execute_batch("PRAGMA query_only=ON;")?;
	let result = (|| -> rusqlite::Result<_> {
		let mut stmt = db.prepare(sql)?;
		let headers: Vec<String> = stmt.column_names().map(String::from).collect();
		let n = headers.len();
		let rows = stmt
			.query_map([], |r| (0..n).map(|i| r.get_ref(i).map(fmt_value)).collect())?
			.collect::<rusqlite::Result<Vec<Vec<String>>>>()?;
		Ok((headers, rows))
	})();
	match result {
		Err(e) => writeln!(out, "error: {e}")?,
		Ok((_, rows)) if rows.is_empty() => writeln!(out, "(no results)")?,
		Ok((headers, rows)) => print_table(out, &headers, &rows)?,
	}
	Ok(())
}

fn print_table(out: &mut impl Write, headers: &[String], rows: &[Vec<String>]) -> io::Result<()> {
	let mut widths: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();
	for row in rows {
		for (w, v) in widths.iter_mut().zip(row) {
			*w = (*w).max(v.chars().count());
		}
	}
	let line = |cells: &[String]| {
		cells.iter().zip(&widths).map(|(c, w)| format!("{c:<w$}")).collect::<Vec<_>>().join("  ")
	};
	writeln!(out, "{}", line(headers))?;
	writeln!(out, "{}", line(&widths.iter().map(|w| "─".repeat(*w)).collect::<Vec<_>>()))?;
	for row in rows {
		writeln!(out, "{}", line(row))?;
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::path::PathBuf;
	use std::process::Command;
	use tempfile::TempDir;

	struct Env {
		tmp: TempDir,
		paths: Paths,
	}

	impl Env {
		fn new() -> Self {
			let tmp = tempfile::tempdir().unwrap();
			let root = fs::canonicalize(tmp.path()).unwrap();
			let paths = Paths::new(root.join("old-db"), root.join("db"));
			fs::create_dir_all(&paths.db_dir).unwrap();
			Self { tmp, paths }
		}

		fn root(&self) -> PathBuf {
			fs::canonicalize(self.tmp.path()).unwrap()
		}

		fn db(&self) -> Connection {
			db::open(&self.paths).unwrap()
		}

		fn repo(&self, name: &str) -> PathBuf {
			let repo = self.root().join(name);
			fs::create_dir_all(&repo).unwrap();
			let git = |args: &[&str]| {
				let ok = Command::new("git")
					.arg("-C")
					.arg(&repo)
					.args(["-c", "commit.gpgsign=false"])
					.args(args)
					.envs([
						("GIT_AUTHOR_NAME", "Test"),
						("GIT_AUTHOR_EMAIL", "t@t"),
						("GIT_COMMITTER_NAME", "Test"),
						("GIT_COMMITTER_EMAIL", "t@t"),
					])
					.output()
					.unwrap()
					.status
					.success();
				assert!(ok, "git {args:?} failed");
			};
			git(&["init", "-q"]);
			git(&["commit", "-q", "--allow-empty", "-m", "init"]);
			repo
		}

		fn track(&self, repos: &[&PathBuf]) {
			let mut db = self.db();
			for r in repos {
				db::update_repo(&mut db, r).unwrap();
			}
		}

		fn run(&self, f: impl FnOnce(&Paths, &mut Vec<u8>) -> Result<()>) -> String {
			let mut out = Vec::new();
			f(&self.paths, &mut out).unwrap();
			String::from_utf8(out).unwrap()
		}
	}

	fn tags(db: &Connection) -> Vec<String> {
		db.prepare("SELECT tag FROM tags ORDER BY tag")
			.unwrap()
			.query_map([], |r| r.get(0))
			.unwrap()
			.collect::<rusqlite::Result<_>>()
			.unwrap()
	}

	#[test]
	fn export_import_roundtrip() {
		let env = Env::new();
		let repo = env.repo("my-project");
		env.track(&[&repo]);
		let db = env.db();
		db.execute("UPDATE repositories SET description = 'A test project'", []).unwrap();
		db.execute_batch("INSERT INTO tags (repo_id, tag) VALUES (1, 'active'), (1, 'work');").unwrap();
		drop(db);

		let file = env.root().join("export.json");
		env.run(|p, o| export(p, o, Some(&file)));
		let data: serde_json::Value = serde_json::from_str(&fs::read_to_string(&file).unwrap()).unwrap();
		assert_eq!(data["version"], 1);
		assert_eq!(data["repositories"].as_array().unwrap().len(), 1);
		assert_eq!(data["repositories"][0]["description"], "A test project");
		assert_eq!(data["repositories"][0]["tags"], json!(["active", "work"]));

		env.db().execute_batch("UPDATE repositories SET description = ''; DELETE FROM tags;").unwrap();
		env.run(|p, o| import(p, o, &file));

		let db = env.db();
		let desc: String = db.query_row("SELECT description FROM repositories", [], |r| r.get(0)).unwrap();
		assert_eq!(desc, "A test project");
		assert_eq!(tags(&db), ["active", "work"]);
	}

	#[test]
	fn export_preserves_key_order() {
		let env = Env::new();
		let repo = env.repo("ordered");
		env.track(&[&repo]);
		env.db().execute("UPDATE repositories SET description = 'x'", []).unwrap();
		let out = env.run(|p, o| export(p, o, None));
		let keys = ["\"version\"", "\"exported_at\"", "\"repositories\"", "\"path\"", "\"name\"", "\"description\"", "\"tags\"", "\"projects\""];
		let positions: Vec<usize> = keys.iter().map(|k| out.find(k).unwrap()).collect();
		assert!(positions.is_sorted(), "{out}");
	}

	#[test]
	fn import_skips_unmatched() {
		let env = Env::new();
		let file = env.root().join("export.json");
		let data = json!({
			"version": 1,
			"exported_at": "2026-01-01T00:00:00+00:00",
			"repositories": [{ "path": "/nonexistent/repo", "name": "ghost", "description": "gone", "tags": ["old"] }],
		});
		fs::write(&file, data.to_string()).unwrap();
		let out = env.run(|p, o| import(p, o, &file));
		assert!(out.contains("skipped 1"), "{out}");
	}

	#[test]
	fn import_rejects_unknown_version() {
		let env = Env::new();
		let file = env.root().join("export.json");
		fs::write(&file, r#"{"version": 2, "repositories": []}"#).unwrap();
		let out = env.run(|p, o| import(p, o, &file));
		assert_eq!(out, "error: unsupported export version: 2\n");
	}

	#[test]
	fn import_merges_tags() {
		let env = Env::new();
		let repo = env.repo("tagged-repo");
		env.track(&[&repo]);
		env.db().execute("INSERT INTO tags (repo_id, tag) VALUES (1, 'existing')", []).unwrap();
		let file = env.root().join("export.json");
		let data = json!({
			"version": 1,
			"repositories": [{ "path": repo, "name": "tagged-repo", "description": "", "tags": ["existing", "new"] }],
		});
		fs::write(&file, data.to_string()).unwrap();
		env.run(|p, o| import(p, o, &file));
		assert_eq!(tags(&env.db()), ["existing", "new"]);
	}

	#[test]
	fn gc_removes_stale() {
		let env = Env::new();
		let repo = env.repo("doomed");
		env.track(&[&repo]);
		fs::remove_dir_all(&repo).unwrap();
		let out = env.run(|p, o| gc(p, o, true));
		assert!(out.contains("removed: doomed"), "{out}");
		let count: i64 = env.db().query_row("SELECT COUNT(*) FROM repositories", [], |r| r.get(0)).unwrap();
		assert_eq!(count, 0);
	}

	#[test]
	fn gc_vacuums() {
		let env = Env::new();
		let repo = env.repo("bulky");
		env.track(&[&repo]);
		let db = env.db();
		for i in 0..200 {
			db.execute("INSERT INTO status_snapshots (repo_id, branch) VALUES (1, ?1)", [format!("branch-{i}")])
				.unwrap();
		}
		drop(db);
		let before = fs::metadata(&env.paths.db_path).unwrap().len();
		env.run(|p, o| gc(p, o, true));
		assert!(fs::metadata(&env.paths.db_path).unwrap().len() <= before);
	}

	#[test]
	fn snapshot_cap() {
		let env = Env::new();
		let repo = env.repo("snappy");
		env.track(&[&repo]);
		let db = env.db();
		for i in 0..150 {
			db.execute(
				"INSERT INTO status_snapshots (repo_id, branch, captured_at) VALUES (1, 'main', datetime('now', ?1))",
				[format!("-{i} minutes")],
			)
			.unwrap();
		}
		db::prune_snapshots(&db).unwrap();
		let count: i64 = db.query_row("SELECT COUNT(*) FROM status_snapshots", [], |r| r.get(0)).unwrap();
		assert_eq!(count, db::SNAPSHOTS_PER_REPO);
	}

	#[test]
	fn snapshot_retention() {
		let env = Env::new();
		let repo = env.repo("old");
		env.track(&[&repo]);
		let db = env.db();
		db.execute(
			"INSERT INTO status_snapshots (repo_id, captured_at) VALUES (1, datetime('now', '-31 days'))",
			[],
		)
		.unwrap();
		db::prune_snapshots(&db).unwrap();
		let count: i64 = db.query_row("SELECT COUNT(*) FROM status_snapshots", [], |r| r.get(0)).unwrap();
		assert_eq!(count, 1);
	}

	fn status_with_tags(tag_list: &[&str]) -> String {
		let env = Env::new();
		let (a, b) = (env.repo("repo-a"), env.repo("repo-b"));
		env.track(&[&a, &b]);
		env.db()
			.execute_batch("INSERT INTO tags (repo_id, tag) VALUES (1, 'work'), (1, 'active'), (2, 'work');")
			.unwrap();
		let tags: Vec<String> = tag_list.iter().map(|t| t.to_string()).collect();
		env.run(|p, o| status(p, o, Sort::Edit, &tags, None))
	}

	#[test]
	fn status_no_tag_shows_all() {
		let out = status_with_tags(&[]);
		assert!(out.contains("repo-a") && out.contains("repo-b"), "{out}");
	}

	#[test]
	fn status_single_tag_filters() {
		let out = status_with_tags(&["active"]);
		assert!(out.contains("repo-a") && !out.contains("repo-b"), "{out}");
	}

	#[test]
	fn status_multiple_tags_require_all() {
		let out = status_with_tags(&["work", "active"]);
		assert!(out.contains("repo-a") && !out.contains("repo-b"), "{out}");
	}

	#[test]
	fn status_unmatched_tag_shows_none() {
		let out = status_with_tags(&["nonexistent"]);
		assert!(out.contains("no repositories tracked"), "{out}");
	}

	#[test]
	fn status_sort_by_name() {
		let env = Env::new();
		let (b, a) = (env.repo("Bravo"), env.repo("alpha"));
		env.track(&[&b, &a]);
		let out = env.run(|p, o| status(p, o, Sort::Name, &[], None));
		assert!(out.find("alpha").unwrap() < out.find("Bravo").unwrap(), "{out}");
	}

	#[test]
	fn db_migration_moves_old_dir() {
		let env = Env::new();
		fs::remove_dir_all(&env.paths.db_dir).unwrap();
		fs::create_dir_all(&env.paths.old_db_dir).unwrap();
		let old = Connection::open(env.paths.old_db_dir.join("repos.db")).unwrap();
		old.execute_batch("CREATE TABLE test_marker (id INTEGER);").unwrap();
		drop(old);

		let db = env.db();
		assert!(env.paths.db_path.exists());
		assert!(!env.paths.old_db_dir.exists());
		let found: i64 = db
			.query_row("SELECT COUNT(*) FROM sqlite_master WHERE name = 'test_marker'", [], |r| r.get(0))
			.unwrap();
		assert_eq!(found, 1);
	}

	#[test]
	fn resolve_by_prefix_and_show() {
		let env = Env::new();
		let repo = env.repo("svelte_app");
		env.track(&[&repo]);
		env.run(|p, o| describe(p, o, "svelte", "a web app"));
		env.run(|p, o| tag(p, o, "svelte_app", "web", false));
		let out = env.run(|p, o| show(p, o, repo.to_str().unwrap()));
		assert!(out.starts_with("  svelte_app\n"), "{out}");
		assert!(out.contains("desc: a web app"), "{out}");
		assert!(out.contains("tags: web"), "{out}");
		assert!(out.contains("clean"), "{out}");
		assert!(out.contains(" init"), "{out}");
		assert_eq!(env.run(|p, o| show(p, o, "nope")), "repo not found: nope\n");
	}

	#[test]
	fn query_is_read_only() {
		let env = Env::new();
		env.db();
		assert_eq!(
			env.run(|p, o| query(p, o, "DELETE FROM repositories")),
			"error: only SELECT queries are allowed\n"
		);
		assert_eq!(env.run(|p, o| query(p, o, "SELECT 1 AS n WHERE 0")), "(no results)\n");
		assert_eq!(env.run(|p, o| query(p, o, "SELECT 1 AS n, 2.0 AS f")), "n  f  \n─  ───\n1  2.0\n");
		let out = env.run(|p, o| query(p, o, "SELECT 1; DROP TABLE repositories"));
		assert!(out.starts_with("error:"), "{out}");
	}

	#[test]
	fn scan_finds_and_prunes() {
		let env = Env::new();
		let ws = env.root().join("ws");
		fs::create_dir_all(&ws).unwrap();
		let repo = env.repo("ws/proj");
		let base = vec![ws.to_string_lossy().into_owned()];
		let out = env.run(|p, o| scan(p, o, &base, false));
		assert!(out.contains("scanned 1 repositories"), "{out}");
		fs::remove_dir_all(&repo).unwrap();
		let out = env.run(|p, o| scan(p, o, &base, false));
		assert!(out.contains("removed 1 stale repos"), "{out}");
	}

	#[test]
	fn project_cli_roundtrip() {
		let env = Env::new();
		let (a, b) = (env.repo("app"), env.repo("lib"));
		env.track(&[&a, &b]);
		assert!(env.run(projects).starts_with("no projects yet"));
		assert_eq!(env.run(|p, o| project(p, o, "app", "suite", false)), "added app to project 'suite'\n");
		env.run(|p, o| project(p, o, "lib", "suite", false));
		assert!(env.run(|p, o| show(p, o, "app")).contains("projects: suite"));
		assert!(env.run(projects).contains("suite    #ef9f27  2"));

		gobs::api::set_project_color(&env.db(), "suite", "#123456").unwrap();
		let file = env.root().join("export.json");
		env.run(|p, o| export(p, o, Some(&file)));
		gobs::api::delete_project(&env.db(), "suite").unwrap();
		env.run(|p, o| project(p, o, "app", "suite", false));
		let out = env.run(|p, o| status(p, o, Sort::Name, &[], Some("suite")));
		assert!(out.contains("app") && !out.contains("lib"), "{out}");
		env.run(|p, o| import(p, o, &file));
		let out = env.run(|p, o| status(p, o, Sort::Name, &[], Some("suite")));
		assert!(out.contains("app") && out.contains("lib"), "{out}");
		assert!(env.run(projects).contains("#123456"), "export restores colors");
	}

	#[test]
	fn fmt_sizes() {
		assert_eq!(fmt_size(512), "512 B");
		assert_eq!(fmt_size(1536), "1.5 KB");
		assert_eq!(fmt_size(3 * 1024 * 1024), "3.0 MB");
	}
}
