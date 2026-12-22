//! Environment variable loading and parsing macros.
//!
//! Each macro provides a `*_from!` variant accepting a custom lookup closure so
//! unit tests can cover missing, empty, whitespace, valid, and invalid cases
//! without mutating process state (no `unsafe` required in Rust Edition 2024).

/// Load a required non-empty, trimmed string using a custom lookup closure.
#[macro_export]
macro_rules! require_env_from {
    ($lookup:expr, $key:expr, $err:expr $(,)?) => {{
        let key: &str = $key;
        let err_fn = $err;
        match ($lookup)(key) {
            ::std::result::Result::Ok(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    ::std::result::Result::Err(err_fn(::std::format!("{key} must not be empty")))
                } else {
                    ::std::result::Result::Ok(trimmed.to_owned())
                }
            }
            ::std::result::Result::Err(_) => ::std::result::Result::Err(err_fn(::std::format!(
                "{key} environment variable is missing"
            ))),
        }
    }};
}

/// Load a required non-empty, trimmed string from `std::env::var`.
#[macro_export]
macro_rules! require_env {
    ($key:expr, $err:expr $(,)?) => {
        $crate::require_env_from!(::std::env::var, $key, $err)
    };
}

/// Load an optional trimmed string using a custom lookup closure.
#[macro_export]
macro_rules! optional_env_from {
    ($lookup:expr, $key:expr, $default:expr $(,)?) => {{
        let key: &str = $key;
        let fallback: &str = $default;
        match ($lookup)(key) {
            ::std::result::Result::Ok(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    fallback.to_owned()
                } else {
                    trimmed.to_owned()
                }
            }
            ::std::result::Result::Err(_) => fallback.to_owned(),
        }
    }};
}

/// Load an optional trimmed string from `std::env::var`.
#[macro_export]
macro_rules! optional_env {
    ($key:expr, $default:expr $(,)?) => {
        $crate::optional_env_from!(::std::env::var, $key, $default)
    };
}

/// Load and parse an optional typed value using a custom lookup closure.
#[macro_export]
macro_rules! parse_env_from {
    ($lookup:expr, $key:expr, $ty:ty, $default:expr, $err:expr $(,)?) => {{
        let key: &str = $key;
        let err_fn = $err;
        match ($lookup)(key) {
            ::std::result::Result::Ok(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    ::std::result::Result::Ok($default)
                } else {
                    trimmed
                        .parse::<$ty>()
                        .map_err(|parse_err| err_fn(::std::format!("invalid {key}: {parse_err}")))
                }
            }
            ::std::result::Result::Err(_) => ::std::result::Result::Ok($default),
        }
    }};
}

/// Load and parse an optional typed value from `std::env::var`.
#[macro_export]
macro_rules! parse_env {
    ($key:expr, $ty:ty, $default:expr, $err:expr $(,)?) => {
        $crate::parse_env_from!(::std::env::var, $key, $ty, $default, $err)
    };
}

/// Load and parse a required typed value using a custom lookup closure.
#[macro_export]
macro_rules! require_parsed_env_from {
    ($lookup:expr, $key:expr, $ty:ty, $err:expr $(,)?) => {{
        let key: &str = $key;
        let err_fn = $err;
        match $crate::require_env_from!($lookup, key, err_fn) {
            ::std::result::Result::Ok(raw) => raw
                .parse::<$ty>()
                .map_err(|parse_err| err_fn(::std::format!("invalid {key}: {parse_err}"))),
            ::std::result::Result::Err(err) => ::std::result::Result::Err(err),
        }
    }};
}

/// Load and parse a required typed value from `std::env::var`.
#[macro_export]
macro_rules! require_parsed_env {
    ($key:expr, $ty:ty, $err:expr $(,)?) => {
        $crate::require_parsed_env_from!(::std::env::var, $key, $ty, $err)
    };
}

pub use crate::{
    optional_env, optional_env_from, parse_env, parse_env_from, require_env, require_env_from,
    require_parsed_env, require_parsed_env_from,
};
