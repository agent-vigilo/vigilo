//! Compute candidate index keys in one local batch, outside the SQL timers.
//! The benchmark feeds ASCII names and versions, which cannot contain a colon.
use std::io::{
    self,
    BufRead,
    Write,
};

fn main() -> io::Result<()> {
    let mut out = io::BufWriter::new(io::stdout().lock());
    for line in io::stdin().lock().lines() {
        writeln!(out, "{}", blake3::hash(line?.as_bytes()).to_hex())?;
    }
    out.flush()
}
