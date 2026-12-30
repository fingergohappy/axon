//! The language of what a user reads. One for the whole process, chosen when the
//! daemon starts. The texts are in [`crate::words`].

use std::{
    cell::Cell,
    sync::atomic::{AtomicBool, Ordering::Relaxed},
};

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Language {
    En,
    Zh,
}

impl Language {
    /// As the system writes it: `zh_CN.UTF-8`, `zh-Hans-US`, `C`.
    pub fn of_locale(name: &str) -> Self {
        let is_chinese = name.get(..2).is_some_and(|l| l.eq_ignore_ascii_case("zh"));
        if is_chinese { Self::Zh } else { Self::En }
    }

    /// From the environment, as other programs do it: the first of these that is set.
    /// Also tells which one.
    pub fn of_env(var: impl Fn(&str) -> Option<String>) -> Option<(Self, &'static str)> {
        ["LC_ALL", "LC_MESSAGES", "LANG"]
            .into_iter()
            .find_map(|name| {
                let value = var(name).filter(|value| !value.is_empty())?;
                Some((Self::of_locale(&value), name))
            })
    }

    pub fn code(self) -> &'static str {
        match self {
            Self::En => "en",
            Self::Zh => "zh",
        }
    }
}

static IS_CHINESE: AtomicBool = AtomicBool::new(false);

thread_local! {
    static HERE: Cell<Option<Language>> = const { Cell::new(None) };
}

pub fn set(language: Language) {
    IS_CHINESE.store(language == Language::Zh, Relaxed);
}

pub fn current() -> Language {
    HERE.get().unwrap_or(match IS_CHINESE.load(Relaxed) {
        true => Language::Zh,
        false => Language::En,
    })
}

/// For tests, which share a process: this language on this thread only.
#[doc(hidden)]
pub fn with<T>(language: Language, run: impl FnOnce() -> T) -> T {
    struct Back(Option<Language>);
    impl Drop for Back {
        fn drop(&mut self) {
            HERE.set(self.0);
        }
    }
    let _back = Back(HERE.replace(Some(language)));
    run()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_variable_that_is_set_decides() {
        let of = |set: &[(&str, &str)]| {
            Language::of_env(|name| {
                let found = set.iter().find(|(key, _)| *key == name);
                found.map(|(_, value)| value.to_string())
            })
        };
        use Language::{En, Zh};
        assert_eq!(of(&[]), None);
        assert_eq!(of(&[("LANG", "zh_CN.UTF-8")]), Some((Zh, "LANG")));
        assert_eq!(of(&[("LANG", "en_US.UTF-8")]), Some((En, "LANG")));
        assert_eq!(of(&[("LANG", "de_DE")]), Some((En, "LANG")));
        let both = [("LC_ALL", ""), ("LC_MESSAGES", "zh_TW"), ("LANG", "en_US")];
        assert_eq!(of(&both), Some((Zh, "LC_MESSAGES")));
        let all = [("LC_ALL", "C.UTF-8"), ("LANG", "zh_CN.UTF-8")];
        assert_eq!(of(&all), Some((En, "LC_ALL")));
        for name in ["zh", "zh-Hans-US", "ZH_cn"] {
            assert_eq!(Language::of_locale(name), Zh, "{name}");
        }
        for name in ["", "z", "C", "POSIX", "en-US", "é"] {
            assert_eq!(Language::of_locale(name), En, "{name}");
        }
    }

    #[test]
    fn a_language_for_one_thread_ends_with_it() {
        assert_eq!(current(), Language::En);
        with(Language::Zh, || {
            assert_eq!(current(), Language::Zh);
            with(Language::En, || assert_eq!(current(), Language::En));
            assert_eq!(current(), Language::Zh);
            let elsewhere = std::thread::spawn(current).join().unwrap();
            assert_eq!(elsewhere, Language::En);
        });
        assert_eq!(current(), Language::En);
    }
}
