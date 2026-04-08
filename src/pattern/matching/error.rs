use std::error::Error;
use std::fmt;

#[derive(Debug)]
pub enum PatternMatcherError {
    ParseError(String),
}

impl fmt::Display for PatternMatcherError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PatternMatcherError::ParseError(e) => write!(f, "Parse error: {e}"),
        }
    }
}

impl Error for PatternMatcherError {}
