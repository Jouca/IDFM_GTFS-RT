//! Tells a webhook (Discord or Slack) when something stops working, and when it comes back.

use std::collections::BTreeSet;
use std::time::Duration;

use serde_json::json;

use super::feeds::FileInfo;
use crate::monitor;

/// Nothing is reported while the process is still loading.
const GRACE: i64 = 900;

/// What is wrong right now.
pub fn problems(files: &[FileInfo], now: i64, started: i64) -> BTreeSet<String> {
    let mut problems = BTreeSet::new();
    if now - started < GRACE {
        return problems;
    }
    for file in files {
        let limit = match file.route {
            Some("/gtfs-rt-trips-idfm") => 600,
            Some("/gtfs-rt-alerts-idfm") => 300,
            _ => continue,
        };
        if file.modified.is_none_or(|m| now - m > limit) {
            problems.insert(format!("Le flux {} ne se met plus à jour", file.name));
        }
    }
    for (name, source) in monitor::snapshot().1 {
        // One failed call is not news
        if source.last_success != source.last_run && now - source.last_success.max(started) > 600 {
            problems.insert(format!("La source {name} est en échec"));
        }
    }
    problems
}

pub fn send(url: &str, text: &str) {
    let agent: ureq::Agent = ureq::Agent::config_builder().timeout_global(Some(Duration::from_secs(10))).build().into();
    let body = json!({ "content": text, "text": text }).to_string();
    if let Err(error) = agent.post(url).header("Content-Type", "application/json").send(body.as_str()) {
        // The error may quote the URL, which is a secret
        let kind = match error {
            ureq::Error::StatusCode(code) => format!("HTTP {code}"),
            _ => "connexion impossible".to_owned(),
        };
        tracing::warn!("Dashboard: notification not sent: {kind}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gtfs::fetch::DataDir;
    use std::path::PathBuf;

    #[test]
    fn a_missing_feed_is_reported_once_the_grace_period_is_over() {
        let nowhere = PathBuf::from("/nonexistent");
        let files = crate::dashboard::feeds::Feeds::new(nowhere.clone(), DataDir(nowhere)).files();
        assert!(problems(&files, GRACE - 1, 0).is_empty());
        let found = problems(&files, GRACE, 0);
        assert!(found.contains("Le flux Alertes ne se met plus à jour"));
        assert!(!found.iter().any(|p| p.contains("GTFS")));
    }
}
