use std::time::{SystemTime, UNIX_EPOCH};

pub fn now_iso() -> String {
	iso(SystemTime::now())
}

/// UTC ISO-8601 with `+00:00` offset, matching Python's `datetime.isoformat()`.
pub fn iso(t: SystemTime) -> String {
	// Mirror Python: float seconds (st_mtime), then round-half-even to microseconds.
	let d = t.duration_since(UNIX_EPOCH).unwrap_or_default();
	let f = d.as_secs() as f64 + d.subsec_nanos() as f64 * 1e-9;
	let total = (f.trunc() as i64) * 1_000_000 + (f.fract() * 1e6).round_ties_even() as i64;
	let (secs, micros) = (total.div_euclid(1_000_000), total.rem_euclid(1_000_000) as u32);
	let (y, m, day) = civil_from_days(secs.div_euclid(86400));
	let rem = secs.rem_euclid(86400);
	let mut s = format!("{y:04}-{m:02}-{day:02}T{:02}:{:02}:{:02}", rem / 3600, rem % 3600 / 60, rem % 60);
	if micros != 0 {
		s += &format!(".{micros:06}");
	}
	s + "+00:00"
}

fn digits(s: &str, start: usize, len: usize) -> Option<i64> {
	let part = s.get(start..start + len)?;
	part.bytes().all(|b| b.is_ascii_digit()).then(|| part.parse().ok())?
}

/// Parses `YYYY-MM-DD[(T| )HH:MM:SS[.frac][Z|±HH:MM]]` to unix seconds. Naive times are UTC.
pub fn parse_iso(s: &str) -> Option<i64> {
	if s.get(4..5)? != "-" || s.get(7..8)? != "-" {
		return None;
	}
	let mut secs = days_from_civil(digits(s, 0, 4)?, digits(s, 5, 2)?, digits(s, 8, 2)?) * 86400;
	let rest = &s[10..];
	if rest.is_empty() {
		return Some(secs);
	}
	let t = rest.strip_prefix('T').or_else(|| rest.strip_prefix(' '))?;
	if t.get(2..3)? != ":" || t.get(5..6)? != ":" {
		return None;
	}
	secs += digits(t, 0, 2)? * 3600 + digits(t, 3, 2)? * 60 + digits(t, 6, 2)?;
	let mut tail = &t[8..];
	if let Some(frac) = tail.strip_prefix('.') {
		tail = frac.trim_start_matches(|c: char| c.is_ascii_digit());
	}
	match tail {
		"" | "Z" => Some(secs),
		_ => {
			let sign = match tail.get(..1)? {
				"+" => 1,
				"-" => -1,
				_ => return None,
			};
			if tail.len() != 6 || tail.get(3..4)? != ":" {
				return None;
			}
			Some(secs - sign * (digits(tail, 1, 2)? * 3600 + digits(tail, 4, 2)? * 60))
		}
	}
}

pub fn relative(s: &str) -> String {
	let Some(then) = parse_iso(s) else {
		return s.to_string();
	};
	let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64;
	match now - then {
		secs if secs < 60 => "just now".into(),
		secs if secs < 3600 => format!("{}m ago", secs / 60),
		secs if secs < 86400 => format!("{}h ago", secs / 3600),
		secs => format!("{}d ago", secs / 86400),
	}
}

// Howard Hinnant's civil calendar algorithms.
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
	let y = if m <= 2 { y - 1 } else { y };
	let era = y.div_euclid(400);
	let yoe = y - era * 400;
	let doy = (153 * ((m + 9) % 12) + 2) / 5 + d - 1;
	let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
	era * 146097 + doe - 719468
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
	let z = z + 719468;
	let era = z.div_euclid(146097);
	let doe = z - era * 146097;
	let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
	let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
	let mp = (5 * doy + 2) / 153;
	let d = doy - (153 * mp + 2) / 5 + 1;
	let m = if mp < 10 { mp + 3 } else { mp - 9 };
	(yoe + era * 400 + i64::from(m <= 2), m, d)
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::time::Duration;

	#[test]
	fn roundtrip() {
		let t = UNIX_EPOCH + Duration::from_micros(1_764_930_245_123_456);
		let s = iso(t);
		assert_eq!(s, "2025-12-05T10:24:05.123456+00:00");
		assert_eq!(parse_iso(&s), Some(1_764_930_245));
	}

	#[test]
	fn whole_seconds_omit_fraction() {
		assert_eq!(iso(UNIX_EPOCH), "1970-01-01T00:00:00+00:00");
		assert_eq!(iso(UNIX_EPOCH + Duration::from_nanos(999_999_600)), "1970-01-01T00:00:01+00:00");
	}

	#[test]
	fn parses_offsets_and_sqlite_format() {
		assert_eq!(parse_iso("2026-01-01T05:00:00+05:00"), Some(1_767_225_600));
		assert_eq!(parse_iso("2025-12-31T19:00:00-05:00"), Some(1_767_225_600));
		assert_eq!(parse_iso("2026-01-01 00:00:00"), Some(1_767_225_600));
		assert_eq!(parse_iso("2026-01-01T00:00:00Z"), Some(1_767_225_600));
		assert_eq!(parse_iso("2024-02-29"), Some(1_709_164_800));
	}

	#[test]
	fn rejects_garbage() {
		assert_eq!(parse_iso("not a date"), None);
		assert_eq!(parse_iso("2026-01-01T00150"), None);
		assert_eq!(relative("garbage"), "garbage");
	}
}
