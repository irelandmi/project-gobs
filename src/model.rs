//! Serializable view types shared by the CLI, the library API and frontends.
//! Compiled without the `db` feature so wasm clients can depend on them.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "db", derive(clap::ValueEnum))]
#[serde(rename_all = "lowercase")]
pub enum Sort {
	#[default]
	Edit,
	Commit,
	Name,
	Lang,
	Mod,
}

/// One row of `gobs status`: a repo plus its latest snapshot counts.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RepoSummary {
	pub id: i64,
	pub name: String,
	pub path: String,
	pub description: String,
	pub branch: String,
	pub lang: String,
	pub staged: i64,
	pub modified: i64,
	pub untracked: i64,
	pub ahead: i64,
	pub behind: i64,
	pub stash: i64,
	pub conflicts: bool,
	pub last_commit: String,
	pub last_edited: String,
	pub tags: Vec<String>,
	pub projects: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Repo {
	pub id: i64,
	pub path: String,
	pub name: String,
	pub description: String,
	pub remote_url: String,
	pub default_branch: String,
	pub current_branch: String,
	pub primary_language: String,
	pub total_commits: i64,
	pub last_updated: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct StatusCounts {
	pub staged: i64,
	pub modified: i64,
	pub untracked: i64,
	pub ahead: i64,
	pub behind: i64,
	pub stashes: i64,
	pub conflicts: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CommitView {
	pub hash: String,
	pub author: String,
	pub date: String,
	pub message: String,
}

/// Everything `gobs show` displays.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RepoDetail {
	pub repo: Repo,
	pub tags: Vec<String>,
	pub projects: Vec<String>,
	pub status: Option<StatusCounts>,
	pub commits: Vec<CommitView>,
}

/// A project, its display color (`#rrggbb`), and how many repos belong to it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectSummary {
	pub name: String,
	pub color: String,
	pub repos: i64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TaskStatus {
	Backlog,
	#[default]
	Todo,
	Doing,
	Done,
}

impl TaskStatus {
	pub const ALL: [TaskStatus; 4] = [Self::Backlog, Self::Todo, Self::Doing, Self::Done];

	pub fn as_str(self) -> &'static str {
		match self {
			Self::Backlog => "backlog",
			Self::Todo => "todo",
			Self::Doing => "doing",
			Self::Done => "done",
		}
	}
}

impl fmt::Display for TaskStatus {
	fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
		f.write_str(self.as_str())
	}
}

impl FromStr for TaskStatus {
	type Err = String;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		Self::ALL.into_iter().find(|t| t.as_str() == s).ok_or_else(|| format!("unknown task status: {s}"))
	}
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Task {
	pub id: i64,
	pub repo_id: Option<i64>,
	pub title: String,
	pub body: String,
	pub status: TaskStatus,
	pub priority: i64,
	pub due: String,
	pub position: f64,
	pub created_at: String,
	pub updated_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct NewTask {
	pub repo_id: Option<i64>,
	pub title: String,
	pub body: String,
	pub status: TaskStatus,
	pub priority: i64,
	pub due: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Note {
	pub id: i64,
	pub repo_id: i64,
	pub body: String,
	pub created_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ScanReport {
	/// Requested base directories that weren't directories.
	pub skipped: Vec<String>,
	pub scanned: Vec<String>,
	/// `(name, path)` of repos removed because their path no longer exists.
	pub removed: Vec<(String, String)>,
}
