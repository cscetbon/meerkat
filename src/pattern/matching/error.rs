use std::error::Error;
use std::fmt;

#[derive(Debug)]
pub enum PatternMatcherError {
    RegexError(regex::Error),
    ParseError(String),
}

impl fmt::Display for PatternMatcherError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PatternMatcherError::RegexError(e) => write!(f, "Regex error: {}", e),
            PatternMatcherError::ParseError(e) => write!(f, "Parse error: {}", e),
        }
    }
}

impl Error for PatternMatcherError {}

impl From<regex::Error> for PatternMatcherError {
    fn from(err: regex::Error) -> PatternMatcherError {
        PatternMatcherError::RegexError(err)
    }
}
