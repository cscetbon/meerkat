mod action;
mod event;
mod matching;
mod output;
mod parser;
mod utils;

use action::ActionPattern;
use event::Event;
use matching::{AliasInfo, Direction, EdgePattern, Pattern};
use output::OutputMapping;
use utils::{
    calculate_full_paths, find_new_elements, get_alias_value_from_cache,
    get_matched_pattern_index_and_store_aliases, is_valid,
};
