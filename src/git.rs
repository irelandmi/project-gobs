use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use crate::time;

const TIMEOUT: Duration = Duration::from_secs(10);

const IGNORE_NAMES: &[&str] = &[".DS_Store", "Thumbs.db", ".env"];
const IGNORE_EXTENSIONS: &[&str] = &["log", "pyc", "pyo", "class", "o", "so", "dylib"];
const IGNORE_DIRS: &[&str] = &[".git", "__pycache__", "node_modules", ".venv", "venv", "target", "build", "dist"];

const LANG_FILES: &[(&str, &str)] = &[
	("Cargo.toml", "Rust"),
	("pyproject.toml", "Python"),
	("setup.py", "Python"),
	("package.json", "TypeScript"),
	("tsconfig.json", "TypeScript"),
	("go.mod", "Go"),
	("pom.xml", "Java"),
	("build.gradle", "Java"),
	("Gemfile", "Ruby"),
	("Package.swift", "Swift"),
];

const LANG_EXTENSIONS: &[(&str, &str)] = &[
	("rs", "Rust"), ("py", "Python"), ("ts", "TypeScript"), ("tsx", "TypeScript"),
	("js", "JavaScript"), ("jsx", "JavaScript"), ("go", "Go"), ("java", "Java"),
	("c", "C"), ("cpp", "C++"), ("cs", "C#"), ("rb", "Ruby"), ("swift", "Swift"),
	("kt", "Kotlin"), ("zig", "Zig"), ("lua", "Lua"), ("ex", "Elixir"),
	("hs", "Haskell"), ("ml", "OCaml"), ("scala", "Scala"), ("dart", "Dart"),
];

/// Runs `git -C repo args...`, returning trimmed stdout on success, or None on failure/timeout.
pub fn run(repo: &Path, args: &[&str]) -> Option<String> {
	let mut child = Command::new("git")
		.arg("-C")
		.arg(repo)
		.args(args)
		.stdin(Stdio::null())
		.stdout(Stdio::piped())
		.stderr(Stdio::null())
		.spawn()
		.ok()?;
	let mut stdout = child.stdout.take()?;
	let (tx, rx) = mpsc::channel();
	thread::spawn(move || {
		let mut buf = Vec::new();
		let _ = stdout.read_to_end(&mut buf);
		let _ = tx.send(buf);
	});
	match rx.recv_timeout(TIMEOUT) {
		Ok(buf) => child
			.wait()
			.ok()?
			.success()
			.then(|| String::from_utf8_lossy(&buf).trim().to_string()),
		Err(_) => {
			let _ = child.kill();
			let _ = child.wait();
			None
		}
	}
}

pub fn is_repo(path: &Path) -> bool {
	run(path, &["rev-parse", "--git-dir"]).is_some()
}

pub fn find_root(path: &Path) -> Option<PathBuf> {
	run(path, &["rev-parse", "--show-toplevel"]).map(PathBuf::from)
}

pub struct RepoInfo {
	pub name: String,
	pub remote_url: String,
	pub default_branch: String,
	pub current_branch: String,
	pub total_commits: i64,
	pub is_shallow: bool,
	pub primary_language: String,
	pub last_edited: String,
}

pub fn repo_info(repo: &Path) -> RepoInfo {
	let tracked = run(repo, &["ls-files", "-z"])
		.map(|raw| raw.split('\0').filter(|f| !f.is_empty()).map(String::from).collect::<Vec<_>>());
	RepoInfo {
		name: repo.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default(),
		remote_url: run(repo, &["remote", "get-url", "origin"]).unwrap_or_default(),
		default_branch: default_branch(repo),
		current_branch: run(repo, &["rev-parse", "--abbrev-ref", "HEAD"]).unwrap_or_default(),
		total_commits: run(repo, &["rev-list", "--count", "HEAD"]).and_then(|s| s.parse().ok()).unwrap_or(0),
		is_shallow: repo.join(".git/shallow").exists(),
		primary_language: detect_language(repo, tracked.as_deref()),
		last_edited: last_edited(repo, tracked.as_deref()),
	}
}

fn default_branch(repo: &Path) -> String {
	if let Some(r) = run(repo, &["symbolic-ref", "refs/remotes/origin/HEAD"]) {
		return r.rsplit('/').next().unwrap_or_default().to_string();
	}
	for candidate in ["main", "master"] {
		if run(repo, &["rev-parse", "--verify", &format!("refs/heads/{candidate}")]).is_some() {
			return candidate.to_string();
		}
	}
	run(repo, &["rev-parse", "--abbrev-ref", "HEAD"]).unwrap_or_else(|| "main".into())
}

pub struct Commit {
	pub hash: String,
	pub author: String,
	pub author_email: String,
	pub date: String,
	pub message: String,
}

pub fn recent_commits(repo: &Path, n: i64) -> Vec<Commit> {
	let Some(raw) = run(repo, &["log", &format!("--max-count={n}"), "--format=%H%x00%an%x00%ae%x00%aI%x00%s"]) else {
		return Vec::new();
	};
	raw.lines()
		.filter_map(|line| {
			let mut p = line.split('\0').map(String::from);
			Some(Commit {
				hash: p.next()?,
				author: p.next()?,
				author_email: p.next()?,
				date: p.next()?,
				message: p.next()?,
			})
		})
		.collect()
}

#[derive(Default, Debug)]
pub struct Status {
	pub branch: String,
	pub ahead: i64,
	pub behind: i64,
	pub staged: Vec<String>,
	pub modified: Vec<String>,
	pub untracked: Vec<String>,
	pub has_conflicts: bool,
	pub stash_count: i64,
}

pub fn status(repo: &Path) -> Status {
	let mut s = run(repo, &["status", "--porcelain=v2", "--branch"])
		.map(|raw| parse_porcelain(&raw))
		.unwrap_or_default();
	s.branch = run(repo, &["rev-parse", "--abbrev-ref", "HEAD"]).unwrap_or_default();
	s.stash_count = run(repo, &["stash", "list"]).map_or(0, |raw| raw.lines().count() as i64);
	s
}

fn parse_porcelain(raw: &str) -> Status {
	let mut s = Status::default();
	for line in raw.lines() {
		if let Some(ab) = line.strip_prefix("# branch.ab ") {
			for p in ab.split_whitespace() {
				if let Some(n) = p.strip_prefix('+') {
					s.ahead = n.parse().unwrap_or(s.ahead);
				} else if let Some(n) = p.strip_prefix('-') {
					s.behind = n.parse().unwrap_or(s.behind);
				}
			}
			continue;
		}
		// Path is the last field; renames ("2") append "\t<orig>" after it.
		let path = match line.get(..2) {
			Some("1 ") => line.splitn(9, ' ').nth(8),
			Some("2 ") => line.splitn(10, ' ').nth(9).and_then(|p| p.split('\t').next()),
			Some("u ") => line.splitn(11, ' ').nth(10),
			Some("? ") => {
				s.untracked.push(line[2..].to_string());
				continue;
			}
			_ => continue,
		};
		let Some(path) = path.map(String::from) else { continue };
		if line.starts_with('u') {
			s.has_conflicts = true;
			s.modified.push(path);
			continue;
		}
		let xy = line.as_bytes().get(2..4).unwrap_or(b"..");
		if xy[0] != b'.' {
			s.staged.push(path.clone());
		}
		if xy[1] != b'.' {
			s.modified.push(path);
		}
	}
	s
}

fn is_ignored(path: &Path) -> bool {
	let name = path.file_name().map(|n| n.to_string_lossy()).unwrap_or_default();
	if IGNORE_NAMES.contains(&name.as_ref()) {
		return true;
	}
	path.extension()
		.map(|e| e.to_string_lossy().to_lowercase())
		.is_some_and(|e| IGNORE_EXTENSIONS.contains(&e.as_str()))
}

/// Newest mtime among tracked files (or all files if git lists none), as UTC ISO-8601.
fn last_edited(repo: &Path, tracked: Option<&[String]>) -> String {
	let files: Vec<PathBuf> = match tracked {
		Some(t) if !t.is_empty() => t.iter().map(|f| repo.join(f)).collect(),
		_ => {
			let mut out = Vec::new();
			walk_files(repo, &mut out);
			out
		}
	};
	files
		.iter()
		.filter(|f| !is_ignored(f))
		.filter_map(|f| fs::metadata(f).ok()?.modified().ok())
		.max()
		.map(time::iso)
		.unwrap_or_default()
}

fn walk_files(dir: &Path, out: &mut Vec<PathBuf>) {
	let Ok(entries) = fs::read_dir(dir) else { return };
	for e in entries.flatten() {
		let path = e.path();
		let Ok(ft) = e.file_type() else { continue };
		if ft.is_dir() {
			if !IGNORE_DIRS.contains(&e.file_name().to_string_lossy().as_ref()) {
				walk_files(&path, out);
			}
		} else if !(ft.is_symlink() && path.is_dir()) {
			out.push(path);
		}
	}
}

fn detect_language(repo: &Path, tracked: Option<&[String]>) -> String {
	if let Some((_, lang)) = LANG_FILES.iter().find(|(f, _)| repo.join(f).exists()) {
		return lang.to_string();
	}
	let mut counts: Vec<(&str, usize)> = Vec::new();
	for f in tracked.unwrap_or_default() {
		let Some(ext) = Path::new(f).extension().map(|e| e.to_string_lossy().to_lowercase()) else { continue };
		let Some((_, lang)) = LANG_EXTENSIONS.iter().find(|(e, _)| *e == ext) else { continue };
		match counts.iter_mut().find(|(l, _)| l == lang) {
			Some((_, n)) => *n += 1,
			None => counts.push((lang, 1)),
		}
	}
	// Ties go to the language seen first.
	counts
		.into_iter()
		.fold(None, |best: Option<(&str, usize)>, c| match best {
			Some(b) if b.1 >= c.1 => Some(b),
			_ => Some(c),
		})
		.map(|(l, _)| l.to_string())
		.unwrap_or_default()
}

/// Directories containing `.git`, at most `max_depth - 1` levels below `base`. Does not descend into repos.
pub fn find_repos(base: &Path, max_depth: usize) -> Vec<PathBuf> {
	fn walk(dir: &Path, depth: usize, max: usize, out: &mut Vec<PathBuf>) {
		if depth >= max {
			return;
		}
		if dir.join(".git").is_dir() {
			out.push(dir.to_path_buf());
			return;
		}
		let Ok(entries) = fs::read_dir(dir) else { return };
		for e in entries.flatten() {
			if e.file_type().is_ok_and(|t| t.is_dir()) {
				walk(&e.path(), depth + 1, max, out);
			}
		}
	}
	let mut out = Vec::new();
	let base = fs::canonicalize(base).unwrap_or_else(|_| base.to_path_buf());
	walk(&base, 0, max_depth, &mut out);
	// String order (not component order) keeps insertion order, and so ties in `status`, identical to the Python version.
	out.sort_by(|a, b| a.as_os_str().cmp(b.as_os_str()));
	out
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn porcelain() {
		let raw = "# branch.oid abc\n# branch.head main\n# branch.ab +2 -3\n\
			1 M. N... 100644 100644 100644 aaa bbb staged.rs\n\
			1 .M N... 100644 100644 100644 aaa bbb dir/with space.rs\n\
			2 R. N... 100644 100644 100644 aaa bbb R100 new.rs\told.rs\n\
			u UU N... 100644 100644 100644 100644 a b c conflict.rs\n\
			? new file.txt";
		let s = parse_porcelain(raw);
		assert_eq!((s.ahead, s.behind), (2, 3));
		assert_eq!(s.staged, ["staged.rs", "new.rs"]);
		assert_eq!(s.modified, ["dir/with space.rs", "conflict.rs"]);
		assert_eq!(s.untracked, ["new file.txt"]);
		assert!(s.has_conflicts);
	}

	#[test]
	fn language_by_extension_count() {
		let dir = tempfile::tempdir().unwrap();
		let files: Vec<String> = ["a.py", "b.rs", "c.rs", "README.md"].map(String::from).into();
		assert_eq!(detect_language(dir.path(), Some(&files)), "Rust");
		let tie: Vec<String> = ["a.py", "b.rs"].map(String::from).into();
		assert_eq!(detect_language(dir.path(), Some(&tie)), "Python");
		fs::write(dir.path().join("go.mod"), "").unwrap();
		assert_eq!(detect_language(dir.path(), Some(&files)), "Go");
	}

	#[test]
	fn find_repos_respects_depth() {
		let dir = tempfile::tempdir().unwrap();
		for p in ["a/.git", "b/c/.git", "b/c/nested/.git", "d/e/f/g/.git"] {
			fs::create_dir_all(dir.path().join(p)).unwrap();
		}
		let base = fs::canonicalize(dir.path()).unwrap();
		let found = find_repos(&base, 4);
		assert_eq!(found, [base.join("a"), base.join("b/c")]);
	}
}
