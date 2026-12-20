mod commands;

use std::io::{self, IsTerminal, Read};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{CommandFactory, Parser, Subcommand};

use commands::realpath;
use gobs::db::{self, Paths};
use gobs::model::Sort;

#[derive(Parser)]
#[command(name = "gobs", about = "gobs — git observatory", version)]
struct Cli {
	#[command(subcommand)]
	command: Option<Cmd>,
}

#[derive(Subcommand)]
enum Cmd {
	/// Discover and register git repos
	Scan {
		/// Directories to scan (default: ~ or $GOBS_WORKSPACE)
		paths: Vec<String>,
		#[arg(short, long)]
		quiet: bool,
	},
	/// Refresh status for one repo
	Update {
		/// Repo path (default: cwd, or "cwd" from hook JSON on stdin)
		path: Option<PathBuf>,
		#[arg(short, long)]
		quiet: bool,
	},
	/// Table of all tracked repos
	Status {
		#[arg(short, long, value_enum, default_value_t = Sort::Edit)]
		sort: Sort,
		/// Filter by tag (repeat to require all)
		#[arg(short, long = "tag", value_name = "TAG")]
		tag: Vec<String>,
		/// Only repos in this project
		#[arg(short, long)]
		project: Option<String>,
	},
	/// Detailed view of a repo
	Show {
		/// Repo name or path
		repo: String,
	},
	/// Set repo description
	Describe {
		/// Repo name or path
		repo: String,
		/// Description text
		text: String,
	},
	/// Add/remove a tag
	Tag {
		/// Repo name or path
		repo: String,
		/// Tag name
		tag: String,
		#[arg(short, long)]
		remove: bool,
	},
	/// Add/remove a repo from a project
	Project {
		/// Repo name or path
		repo: String,
		/// Project name
		project: String,
		#[arg(short, long)]
		remove: bool,
	},
	/// List projects and their repo counts
	Projects,
	/// Export descriptions, tags and projects
	Export {
		/// Output file (default: stdout)
		file: Option<PathBuf>,
	},
	/// Import descriptions, tags and projects
	Import {
		/// JSON file to import
		file: PathBuf,
	},
	/// Remove stale repos and vacuum
	Gc {
		/// Skip confirmation
		#[arg(short, long)]
		yes: bool,
	},
	/// Run read-only SQL
	Query {
		/// SQL query
		sql: String,
	},
}

/// Claude Code hooks pipe JSON with a "cwd" field on stdin.
fn hook_cwd() -> Option<PathBuf> {
	let stdin = io::stdin();
	if stdin.is_terminal() {
		return None;
	}
	let mut s = String::new();
	stdin.lock().read_to_string(&mut s).ok()?;
	let v: serde_json::Value = serde_json::from_str(&s).ok()?;
	v.get("cwd")?.as_str().map(PathBuf::from)
}

fn run(cmd: Cmd) -> db::Result<()> {
	let paths = Paths::from_home();
	let out = &mut io::stdout().lock();
	match cmd {
		Cmd::Scan { paths: bases, quiet } => commands::scan(&paths, out, &bases, quiet),
		Cmd::Update { path, quiet } => {
			let target = path.or_else(hook_cwd).unwrap_or_else(|| PathBuf::from("."));
			commands::update(&paths, out, &realpath(target), quiet)
		}
		Cmd::Status { sort, tag, project } => commands::status(&paths, out, sort, &tag, project.as_deref()),
		Cmd::Show { repo } => commands::show(&paths, out, &repo),
		Cmd::Describe { repo, text } => commands::describe(&paths, out, &repo, &text),
		Cmd::Tag { repo, tag, remove } => commands::tag(&paths, out, &repo, &tag, remove),
		Cmd::Project { repo, project, remove } => commands::project(&paths, out, &repo, &project, remove),
		Cmd::Projects => commands::projects(&paths, out),
		Cmd::Export { file } => commands::export(&paths, out, file.as_deref()),
		Cmd::Import { file } => commands::import(&paths, out, Path::new(&file)),
		Cmd::Gc { yes } => commands::gc(&paths, out, yes),
		Cmd::Query { sql } => commands::query(&paths, out, &sql),
	}
}

fn main() -> ExitCode {
	let Some(cmd) = Cli::parse().command else {
		let _ = Cli::command().print_help();
		return ExitCode::SUCCESS;
	};
	match run(cmd) {
		Ok(()) => ExitCode::SUCCESS,
		Err(e) => {
			eprintln!("error: {e}");
			ExitCode::FAILURE
		}
	}
}
