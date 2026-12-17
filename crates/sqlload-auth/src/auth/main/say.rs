//! Telling the person at the terminal what a sign-in needs from them.

use std::io::Write;

/// Tell the person signing in what to do, on stderr so stdout stays the command's output.
pub fn say(text: &str) {
    let _ = writeln!(std::io::stderr(), "{text}");
}
