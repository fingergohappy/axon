//! The settings of a daemon that a test starts. None may reach the relay that
//! is in use, and without a setting a daemon uses that one.
use axon_proto::config::NodeConfig;
use std::{fs, path::Path};

pub fn write(path: &Path, text: &str) {
    fs::write(path, format!("push_relay_url = \"off\"\n{text}")).unwrap();
}

/// Before each start, for a file that was written in another way.
pub fn assert_push_is_off(path: &Path) {
    let config: NodeConfig = fs::read_to_string(path).unwrap().parse().unwrap();
    assert!(
        config.push_relay().is_none(),
        "push_relay_url = \"off\" is missing in {}",
        path.display()
    );
}
