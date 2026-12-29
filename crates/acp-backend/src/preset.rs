#![forbid(unsafe_code)]

use std::fmt;

use serde::{Deserialize, Serialize};

/// Disallowed launch flags that would bypass explicit user permission approval.
pub const FORBIDDEN_LAUNCH_FLAGS: &[&str] = &["--dangerously-skip-permissions"];

/// Error returned when constructing or validating an [`AcpPreset`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PresetError {
    EmptyKey,
    EmptyCommand,
    ForbiddenFlag(String),
}

impl fmt::Display for PresetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyKey => f.write_str("ACP preset key must not be empty"),
            Self::EmptyCommand => f.write_str("ACP preset command must not be empty"),
            Self::ForbiddenFlag(flag) => {
                write!(f, "ACP launch args must not include forbidden flag: {flag}")
            }
        }
    }
}

impl std::error::Error for PresetError {}

/// Process launch preset for an ACP-compatible agent binary.
///
/// Environment variables are inherited as-is without reading credentials or
/// rewriting API/BaseURL variables.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcpPreset {
    pub key: String,
    pub display_name: String,
    pub command: String,
    pub args: Vec<String>,
}

impl AcpPreset {
    /// Built-in preset for the official Antigravity ACP command (`agy acp`).
    #[must_use]
    pub fn antigravity() -> Self {
        Self {
            key: "antigravity".to_owned(),
            display_name: "Antigravity".to_owned(),
            command: "agy".to_owned(),
            args: vec!["acp".to_owned()],
        }
    }

    /// Construct a custom ACP agent preset after validating launch arguments.
    #[inline]
    pub fn custom(
        key: impl Into<String>,
        display_name: impl Into<String>,
        command: impl Into<String>,
        args: Vec<String>,
    ) -> Result<Self, PresetError> {
        Self::custom_inner(key.into(), command.into(), display_name.into(), args)
    }

    fn custom_inner(
        key: String,
        command: String,
        display_name: String,
        args: Vec<String>,
    ) -> Result<Self, PresetError> {
        if key.trim().is_empty() {
            return Err(PresetError::EmptyKey);
        }
        if command.trim().is_empty() {
            return Err(PresetError::EmptyCommand);
        }
        validate_launch_args(&args)?;
        Ok(Self {
            key,
            display_name: if display_name.trim().is_empty() {
                command.clone()
            } else {
                display_name
            },
            command,
            args,
        })
    }

    /// Validate that this preset's launch command and arguments obey safety rules.
    pub fn validate(&self) -> Result<(), PresetError> {
        if self.key.trim().is_empty() {
            return Err(PresetError::EmptyKey);
        }
        if self.command.trim().is_empty() {
            return Err(PresetError::EmptyCommand);
        }
        validate_launch_args(&self.args)
    }
}

/// Validate launch arguments to ensure permission-bypass flags are never injected.
pub fn validate_launch_args(args: &[String]) -> Result<(), PresetError> {
    for arg in args {
        let normalized = arg.trim();
        for forbidden in FORBIDDEN_LAUNCH_FLAGS {
            if normalized == *forbidden
                || normalized
                    .strip_prefix(forbidden)
                    .is_some_and(|rest| rest.starts_with('='))
            {
                return Err(PresetError::ForbiddenFlag(normalized.to_owned()));
            }
        }
    }
    Ok(())
}

/// Return the built-in ACP presets shipped with this crate.
#[must_use]
pub fn builtin_presets() -> Vec<AcpPreset> {
    vec![AcpPreset::antigravity()]
}
