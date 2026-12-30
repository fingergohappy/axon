//! The language of the texts for the user, settled when the daemon starts.

use axon_proto::language::{self, Language};
use axum::Json;

use crate::Api;

/// As in the configuration, or else that of the system.
pub fn settle(configured: Option<Language>) {
    let (chosen, from) = match configured {
        Some(chosen) => (chosen, "config.toml"),
        None => Language::of_env(|name| std::env::var(name).ok())
            .or_else(of_mac)
            .unwrap_or((Language::En, "default")),
    };
    language::set(chosen);
    tracing::info!(
        language = chosen.code(),
        from,
        "language of the texts for the user"
    );
}

/// The service of a Mac gets no locale from launchd.
fn of_mac() -> Option<(Language, &'static str)> {
    if cfg!(not(target_os = "macos")) {
        return None;
    }
    let shown = std::process::Command::new("/usr/bin/defaults")
        .args(["read", "-g", "AppleLanguages"])
        .output()
        .ok()?;
    let shown = String::from_utf8_lossy(&shown.stdout);
    Some((
        Language::of_locale(first_language(&shown)?),
        "AppleLanguages",
    ))
}

/// `defaults` writes a list as `(\n    "zh-Hans-US",\n    en\n)`.
fn first_language(shown: &str) -> Option<&str> {
    shown
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_')
        .find(|word| !word.is_empty())
}

/// For `axon service status`: only the daemon knows what its system has told it.
pub(crate) async fn show() -> Api<Language> {
    Ok(Json(language::current()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_language_of_a_mac_counts() {
        let of = |shown| first_language(shown).map(Language::of_locale);
        let chinese = "(\n    \"zh-Hans-US\",\n    \"en-US\"\n)\n";
        assert_eq!(of(chinese), Some(Language::Zh));
        assert_eq!(of("(\n    en,\n    \"zh-Hans\"\n)\n"), Some(Language::En));
        assert_eq!(of("(\n)\n"), None);
        assert_eq!(of(""), None);
    }
}
