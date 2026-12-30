//! Words that Axon only recognizes: those of agents, and those that older versions
//! have written. They do not follow the language of this machine.

/// Not a text. Clients show their own words for exactly this, and older ones know
/// no other.
pub const SEND_NOW: &str = "立即发送";

/// How the report of an agent starts in a channel document.
pub const REPORT_HEADINGS: [&str; 2] = ["## Report", "## 回报"];

/// What older versions wrote before the path of an image and of any other file.
pub const FILE_LINES: [&str; 2] = ["图片在", "文件在"];

/// In the message of an agent that wants permission.
pub const PERMISSION: [&str; 5] = ["permission", "approve", "allow", "授权", "权限"];

/// In the status line of an agent: how much of its quota is used.
pub const QUOTA_USED: [&str; 4] = ["used", "usage", "已用", "用"];

/// In the status line of an agent: how much of its quota is left.
pub const QUOTA_LEFT: [&str; 7] = [
    "left",
    "remaining",
    "rem",
    "available",
    "avail",
    "剩余",
    "剩",
];
