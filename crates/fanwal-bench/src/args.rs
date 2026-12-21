use std::collections::HashMap;
use std::path::PathBuf;
use std::str::FromStr;

use fanwal::IoMode;

/// `command --key value ...`.
pub(crate) struct Args {
    command: Option<String>,
    values: HashMap<String, String>,
}

impl Args {
    pub(crate) fn parse(mut args: impl Iterator<Item = String>) -> Args {
        let command = args.next();
        let mut values = HashMap::new();
        while let Some(key) = args.next() {
            let key = key.trim_start_matches("--").to_owned();
            let value = args.next().unwrap_or_default();
            values.insert(key, value);
        }
        Args { command, values }
    }

    pub(crate) fn command(&self) -> Option<&str> {
        self.command.as_deref()
    }

    pub(crate) fn get<T: FromStr>(&self, key: &str, default: T) -> Result<T, String> {
        match self.values.get(key) {
            None => Ok(default),
            Some(value) => value
                .parse()
                .map_err(|_| format!("--{key}: can't parse {value:?}")),
        }
    }

    pub(crate) fn dir(&self) -> Result<PathBuf, String> {
        self.values
            .get("dir")
            .map(PathBuf::from)
            .ok_or_else(|| "--dir is required".to_owned())
    }

    pub(crate) fn mode(&self) -> Result<IoMode, String> {
        parse_mode(self.values.get("mode").map_or("auto", String::as_str))
    }
}

pub(crate) fn parse_mode(mode: &str) -> Result<IoMode, String> {
    match mode {
        "auto" => Ok(IoMode::Auto),
        "direct" => Ok(IoMode::Direct),
        "buffered" => Ok(IoMode::Buffered),
        other => Err(format!("--mode: {other:?} is not auto, direct or buffered")),
    }
}

pub(crate) fn mode_name(mode: IoMode) -> &'static str {
    match mode {
        IoMode::Direct => "direct",
        IoMode::Buffered => "buffered",
        _ => "auto",
    }
}
