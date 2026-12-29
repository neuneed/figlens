//! Time and memory of the node index against the full decode. Prints counts, never names or text.
//!
//! `node-index-probe <file.fig> open|index|decode|check`: one mode for each process, because the peak
//! of a process never goes down. `check` compares the index with the decoded nodes.
use std::error::Error;
use std::path::Path;
use std::time::Instant;

use figlens::{Document, NodeEntry, Tree, guid_key};
use kiwi_schema::Value;
use serde_json::{Value as Json, json};

fn stage<T>(name: &str, rows: &mut Vec<Json>, action: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let value = action();
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    // Linux only; `null` on other systems.
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let peak = status.lines().find_map(|line| {
        line.strip_prefix("VmHWM:")?
            .split_whitespace()
            .next()?
            .parse::<u64>()
            .ok()
    });
    rows.push(json!({"stage": name, "ms": ms, "peakRssKiB": peak}));
    value
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [file, mode] = args.as_slice() else {
        return Err("usage: node-index-probe <file.fig> open|index|decode|check".into());
    };
    let mut rows = Vec::new();
    let document = stage("open", &mut rows, || Document::open(Path::new(file)))?;
    let mut nodes = Json::Null;
    let mut index_bytes = Json::Null;
    match mode.as_str() {
        "open" => {}
        "index" => {
            let index = stage("index", &mut rows, || document.node_index())?;
            nodes = index.len().into();
            // The peak of the process hides it: opening the file needs more.
            let keys: usize = index
                .iter()
                .filter_map(|n| n.key.as_deref())
                .map(str::len)
                .sum();
            index_bytes = (index.capacity() * size_of::<NodeEntry>() + keys).into();
        }
        "decode" => {
            let message = stage("preflightDecode", &mut rows, || document.message())?;
            nodes = stage("tree", &mut rows, || Tree::new(&message))
                .nodes
                .len()
                .into();
        }
        "check" => {
            let index = document.node_index()?;
            let message = document.message()?;
            let Some(Value::Array(decoded)) = message.get("nodeChanges") else {
                return Err("no nodeChanges".into());
            };
            let id = |guid: Option<(u32, u32)>| guid.map(|(s, l)| format!("{s}:{l}"));
            let same = index.len() == decoded.len()
                && index.iter().zip(decoded).all(|(entry, node)| {
                    let parent = node.get("parentIndex").and_then(|p| p.get("guid"));
                    id(entry.guid) == node.get("guid").and_then(guid_key)
                        && id(entry.parent) == parent.and_then(guid_key)
                        && entry.node_type
                            == node.get("type").and_then(|kind| match kind {
                                Value::Enum(_, name) => Some(*name),
                                _ => None,
                            })
                        && entry.key.as_deref() == node.get("key").map(|key| key.as_string())
                });
            if !same {
                return Err("the index and the decoded nodes differ".into());
            }
            nodes = index.len().into();
        }
        _ => return Err("the mode is open, index, decode or check".into()),
    }
    println!(
        "{}",
        json!({"mode": mode, "nodes": nodes, "indexBytes": index_bytes, "stages": rows})
    );
    Ok(())
}
