//! Human-friendly formatting helpers shared across all `oxdrive` UI frontends.

use chrono::{DateTime, Utc};

pub fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    const TB: f64 = GB * 1024.0;

    let b = bytes as f64;
    if bytes < 1024 {
        format!("{bytes} B")
    } else if b < MB {
        format!("{:.1} KB", b / KB)
    } else if b < GB {
        format!("{:.1} MB", b / MB)
    } else if b < TB {
        format!("{:.2} GB", b / GB)
    } else {
        format!("{:.2} TB", b / TB)
    }
}

pub fn format_percent(done: u64, total: Option<u64>) -> Option<u8> {
    let t = total?;
    if t == 0 {
        return Some(100);
    }
    let pct = ((done.min(t) as f64 / t as f64) * 100.0).round() as u8;
    Some(pct.min(100))
}

pub fn format_relative_time(ts: DateTime<Utc>, now: DateTime<Utc>) -> String {
    let secs = now.signed_duration_since(ts).num_seconds();
    if secs < 5 {
        "just now".into()
    } else if secs < 60 {
        format!("{secs}s ago")
    } else if secs < 3600 {
        format!("{}m ago", secs / 60)
    } else if secs < 86_400 {
        format!("{}h ago", secs / 3600)
    } else {
        format!("{}d ago", secs / 86_400)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    #[test]
    fn formats_byte_units_cleanly() {
        assert_eq!(format_bytes(0), "0 B");
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(1536), "1.5 KB");
        assert_eq!(format_bytes(14 * 1024 * 1024), "14.0 MB");
        assert_eq!(format_bytes(1_503_238_553), "1.40 GB");
    }

    #[test]
    fn formats_relative_times() {
        let now = Utc::now();
        assert_eq!(
            format_relative_time(now - Duration::seconds(2), now),
            "just now"
        );
        assert_eq!(
            format_relative_time(now - Duration::seconds(18), now),
            "18s ago"
        );
        assert_eq!(
            format_relative_time(now - Duration::minutes(7), now),
            "7m ago"
        );
        assert_eq!(
            format_relative_time(now - Duration::hours(3), now),
            "3h ago"
        );
        assert_eq!(format_relative_time(now - Duration::days(2), now), "2d ago");
    }
}
