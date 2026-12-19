use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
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

pub struct Snapshot {
	pub path: PathBuf,
	pub info: RepoInfo,
	pub commits: Vec<Commit>,
	pub status: Status,
}

/// Everything gobs records about a repo, or None if `repo` isn't a git work tree.
pub fn snapshot(repo: &Path, max_commits: i64) -> Option<Snapshot> {
	let status = status(repo)?;
	Some(Snapshot {
		path: repo.to_path_buf(),
		info: repo_info(repo, &status.branch),
		commits: recent_commits(repo, max_commits),
		status,
	})
}

/// `snapshot` for each repo, run across a thread pool. Results keep the input order.
pub fn snapshot_all(repos: &[PathBuf], max_commits: i64) -> Vec<Option<Snapshot>> {
	let workers = thread::available_parallelism().map_or(4, |n| n.get()).min(repos.len()).max(1);
	let next = AtomicUsize::new(0);
	let mut results: Vec<Option<Snapshot>> = repos.iter().map(|_| None).collect();
	thread::scope(|scope| {
		let handles: Vec<_> = (0..workers)
			.map(|_| {
				scope.spawn(|| {
					let mut done = Vec::new();
					loop {
						let i = next.fetch_add(1, Ordering::Relaxed);
						let Some(repo) = repos.get(i) else { break done };
						done.push((i, snapshot(repo, max_commits)));
					}
				})
			})
			.collect();
		for h in handles {
			for (i, snap) in h.join().expect("snapshot worker panicked") {
				results[i] = snap;
			}
		}
	});
	results
}

fn repo_info(repo: &Path, current_branch: &str) -> RepoInfo {
	let tracked = run(repo, &["ls-files", "-z"])
		.map(|raw| raw.split('\0').filter(|f| !f.is_empty()).map(String::from).collect::<Vec<_>>());
	RepoInfo {
		name: repo.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default(),
		remote_url: run(repo, &["remote", "get-url", "origin"]).unwrap_or_default(),
		default_branch: default_branch(repo, current_branch),
		current_branch: current_branch.to_string(),
		total_commits: run(repo, &["rev-list", "--count", "HEAD"]).and_then(|s| s.parse().ok()).unwrap_or(0),
		is_shallow: repo.join(".git/shallow").exists(),
		primary_language: detect_language(repo, tracked.as_deref()),
		last_edited: last_edited(repo, tracked.as_deref()),
	}
}

/// origin's HEAD, else local main/master, else the current branch. One git call for all three lookups.
fn default_branch(repo: &Path, current_branch: &str) -> String {
	let raw = run(
		repo,
		&["for-each-ref", "--format=%(refname)%00%(symref)", "refs/remotes/origin/HEAD", "refs/heads/main", "refs/heads/master"],
	)
	.unwrap_or_default();
	pick_default_branch(&raw, current_branch)
}

fn pick_default_branch(for_each_ref: &str, current_branch: &str) -> String {
	let refs: Vec<(&str, &str)> = for_each_ref.lines().map(|l| l.split_once('\0').unwrap_or((l, ""))).collect();
	let origin_head = refs.iter().find(|(r, _)| *r == "refs/remotes/origin/HEAD");
	if let Some(branch) = origin_head.and_then(|(_, target)| target.strip_prefix("refs/remotes/origin/")) {
		return branch.to_string();
	}
	for candidate in ["main", "master"] {
		if refs.iter().any(|(r, _)| r.strip_prefix("refs/heads/") == Some(candidate)) {
			return candidate.to_string();
		}
	}
	if current_branch.is_empty() { "main".into() } else { current_branch.into() }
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

/// None if `repo` isn't a git work tree. `--show-stash` needs git 2.35+.
fn status(repo: &Path) -> Option<Status> {
	run(repo, &["status", "--porcelain=v2", "--branch", "--show-stash"]).map(|raw| parse_porcelain(&raw))
}

fn parse_porcelain(raw: &str) -> Status {
	let mut s = Status::default();
	for line in raw.lines() {
		if let Some(head) = line.strip_prefix("# branch.head ") {
			s.branch = if head == "(detached)" { "HEAD".into() } else { head.into() };
			continue;
		}
		if let Some(n) = line.strip_prefix("# stash ") {
			s.stash_count = n.parse().unwrap_or(0);
			continue;
		}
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
		let raw = "# branch.oid abc\n# branch.head main\n# branch.ab +2 -3\n# stash 4\n\
			1 M. N... 100644 100644 100644 aaa bbb staged.rs\n\
			1 .M N... 100644 100644 100644 aaa bbb dir/with space.rs\n\
			2 R. N... 100644 100644 100644 aaa bbb R100 new.rs\told.rs\n\
			u UU N... 100644 100644 100644 100644 a b c conflict.rs\n\
			? new file.txt";
		let s = parse_porcelain(raw);
		assert_eq!((s.branch.as_str(), s.ahead, s.behind, s.stash_count), ("main", 2, 3, 4));
		assert_eq!(parse_porcelain("# branch.head (detached)").branch, "HEAD");
		assert_eq!(s.staged, ["staged.rs", "new.rs"]);
		assert_eq!(s.modified, ["dir/with space.rs", "conflict.rs"]);
		assert_eq!(s.untracked, ["new file.txt"]);
		assert!(s.has_conflicts);
	}

	#[test]
	fn default_branch_precedence() {
		let all = "refs/heads/main\0\nrefs/heads/master\0\nrefs/remotes/origin/HEAD\0refs/remotes/origin/release/v2";
		assert_eq!(pick_default_branch(all, "dev"), "release/v2");
		assert_eq!(pick_default_branch("refs/heads/main/x\0\nrefs/heads/master\0", "dev"), "master");
		assert_eq!(pick_default_branch("", "dev"), "dev");
		assert_eq!(pick_default_branch("", ""), "main");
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
