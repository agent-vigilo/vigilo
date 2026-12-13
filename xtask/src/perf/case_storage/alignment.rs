//! Paired execution chunk comparison over a single immutable snapshot.
//! Each policy consumes the same authored order and respects the worker cap.
//! Only bounded record locations are materialized. Reads load at most four
//! encoded objects per batch, even for fragmented revision logs.

use super::*;

#[derive(Default, Serialize, PartialEq, Debug)]
pub(super) struct Traffic {
    reads: usize,
    bytes: usize,
}

type Location<'a> = (&'a Segment, usize);

/// A cold page fetches each distinct object once, even for a scattered sort.
pub(super) fn project(chunk: &[Location<'_>]) -> Result<Traffic> {
    let mut projected = Traffic::default();
    let mut seen = BTreeSet::new();
    for &(segment, offset) in chunk {
        ensure!(offset < segment.count, "invalid record location");
        if seen.insert(&segment.digest) {
            projected.reads += 1;
            projected.bytes += segment.size;
        }
    }
    Ok(projected)
}

/// Fetch each touched object once per chunk. Replay batches immediately so
/// even fragmented chunks retain at most four encoded segment buffers.
pub(super) fn fetch(
    dir: &Path,
    chunk: &[Location<'_>],
    traffic: &mut Traffic,
    replay: bool,
) -> Result<(Vec<Value>, u64, u64)> {
    fetch_with(chunk, traffic, replay, |segment| read(dir, segment))
}

/// Keep request grouping, decode and ordering identical for disk and Ceph.
pub(super) fn fetch_with(
    chunk: &[Location<'_>],
    traffic: &mut Traffic,
    replay: bool,
    mut load: impl FnMut(&Segment) -> Result<Vec<u8>>,
) -> Result<(Vec<Value>, u64, u64)> {
    let mut groups = BTreeMap::new();
    for (position, &(segment, offset)) in chunk.iter().enumerate() {
        groups
            .entry(&segment.digest)
            .or_insert_with(|| (segment, Vec::new()))
            .1
            .push((position, offset));
    }
    let groups: Vec<_> = groups.into_values().collect();
    let mut result = vec![Value::Null; chunk.len()];
    let mut cold = 0;
    let mut warm = 0;
    for batch in groups.chunks(4) {
        let now = Instant::now();
        let buffers = batch
            .iter()
            .map(|(segment, _)| load(segment))
            .collect::<Result<Vec<_>>>()?;
        let unpack = |output: &mut [Value]| -> Result<()> {
            for ((segment, positions), bytes) in batch.iter().zip(&buffers) {
                let mut records = decode(segment, bytes)?;
                for &(position, offset) in positions {
                    output[position] =
                        records.get_mut(offset).context("bad segment offset")?["source"].take();
                }
            }
            Ok(())
        };
        unpack(&mut result)?;
        cold += now.elapsed().as_nanos() as u64;
        if replay {
            let mut repeated = vec![Value::Null; chunk.len()];
            let now = Instant::now();
            unpack(&mut repeated)?;
            warm += now.elapsed().as_nanos() as u64;
            for (_, positions) in batch {
                ensure!(
                    positions.iter().all(|&(i, _)| repeated[i] == result[i]),
                    "incorrect warm replay"
                );
            }
        }
        traffic.reads += batch.len();
        traffic.bytes += buffers.iter().map(Vec::len).sum::<usize>();
    }
    Ok((result, cold, warm))
}

pub(super) fn distribution(mut ns: Vec<u64>) -> Value {
    ns.sort_unstable();
    json!({"p50_ns":ns[ns.len().div_ceil(2)-1],"p95_ns":ns[(ns.len()*95).div_ceil(100)-1],
            "total_ns":ns.iter().sum::<u64>()})
}

#[derive(Clone, Copy)]
pub(super) enum Policy {
    Fixed,
    File,
    Segment,
    Packed,
}

/// Return nonempty, contiguous chunk lengths in publication order. A segment
/// can recur after another revision, so only consecutive locations coalesce.
pub(super) fn plan(
    policy: Policy,
    locations: &[Location<'_>],
    files: &Files,
) -> Result<Vec<usize>> {
    let mut chunks = Vec::new();
    match policy {
        Policy::Fixed => chunks.extend(locations.chunks(WIDTH).map(<[_]>::len)),
        Policy::File => {
            for file in files {
                chunks.extend(file.cases.chunks(WIDTH).map(<[_]>::len));
            }
        }
        Policy::Segment | Policy::Packed => {
            for run in locations.chunk_by(|a, b| a.0.digest == b.0.digest) {
                ensure!(run.len() <= WIDTH, "segment run exceeds worker limit");
                if matches!(policy, Policy::Packed)
                    && let Some(last) = chunks.last_mut()
                    && *last + run.len() <= WIDTH
                {
                    *last += run.len();
                } else {
                    chunks.push(run.len());
                }
            }
        }
    }
    ensure!(
        !chunks.is_empty()
            && chunks.iter().sum::<usize>() == locations.len()
            && chunks.iter().all(|n| (1..=WIDTH).contains(n)),
        "invalid chunk coverage"
    );
    Ok(chunks)
}

/// Count unique object fetches per task. Validate decoded case order independently
/// at checkpoints. The measured region excludes planning and oracle checks.
fn scan(
    dir: &Path,
    locations: &[Location<'_>],
    files: &Files,
    padding: &str,
    lengths: &[usize],
    timed: bool,
) -> Result<Value> {
    let mut cold = Vec::new();
    let mut warm = Vec::new();
    let mut projected = Traffic::default();
    let mut actual = Traffic::default();
    let mut expected = files.iter().flat_map(|file| &file.cases);
    let mut remaining = locations;
    for &count in lengths {
        let (chunk, rest) = remaining.split_at(count);
        remaining = rest;
        let traffic = project(chunk)?;
        projected.reads += traffic.reads;
        projected.bytes += traffic.bytes;
        if timed {
            let (sources, c, w) = fetch(dir, chunk, &mut actual, true)?;
            ensure!(sources.len() == count, "chunk size mismatch");
            for source in sources {
                ensure!(
                    Some(source) == expected.next().map(|case| case.source(padding)),
                    "incorrect chunk membership"
                );
            }
            cold.push(c);
            warm.push(w);
        }
    }
    let mut result = json!({"chunks":lengths.len(),"cases":locations.len(),
        "singletons":lengths.iter().filter(|&&n|n==1).count(),
        "segment_reads":projected.reads,"bytes":projected.bytes});
    if timed {
        ensure!(
            expected.next().is_none()
                && actual.bytes == projected.bytes
                && actual.reads == projected.reads,
            "incorrect scan"
        );
        result["cold"] = distribution(cold);
        result["warm"] = distribution(warm);
    }
    Ok(result)
}

pub(super) fn compare(
    dir: &Path,
    locations: &[Location<'_>],
    files: &Files,
    padding: &str,
    timed: bool,
) -> Result<Value> {
    ensure!(
        locations.len() == files.iter().map(|file| file.cases.len()).sum::<usize>(),
        "incomplete record locations"
    );
    let mut result = json!({});
    for (name, policy) in [
        ("fixed", Policy::Fixed),
        ("file", Policy::File),
        ("segment", Policy::Segment),
        ("packed", Policy::Packed),
    ] {
        let lengths = plan(policy, locations, files)?;
        result[name] = scan(dir, locations, files, padding, &lengths, timed)?;
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packed_chunks_combine_whole_neighbors_and_preserve_the_cap() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let mut files = initial(Shape::Balanced, 1000);
        files.truncate(4);
        for (file, n) in files.iter_mut().zip([30, 70, 1, 100]) {
            file.cases.truncate(n);
        }
        let (segments, sample) = publish(
            temp.path(),
            &files,
            "",
            Layout::PerFile,
            &mut PageIndex::new(),
        )?;
        let result = super::super::scan(temp.path(), &segments, &files, "", &sample, true)?;
        assert_eq!(result["fixed"]["segment_reads"], 5);
        assert_eq!(result["file"]["chunks"], 4);
        assert_eq!(result["segment"]["chunks"], 4);
        assert_eq!(result["packed"]["chunks"], 3);
        assert_eq!(result["packed"]["segment_reads"], 4);
        assert_eq!(result["packed"]["singletons"], 1);
        assert_eq!(result["packed"]["bytes"], sample.bytes);
        Ok(())
    }

    #[test]
    fn separated_revisions_cannot_be_reordered_to_align_a_chunk() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let files = initial(Shape::Single, 3);
        let (mut segments, _) = publish(
            dir.path(),
            &files,
            "",
            Layout::Sequential,
            &mut PageIndex::new(),
        )?;
        let mut other = segments[0].clone();
        other.digest = "other".into();
        let s = segments.pop().unwrap();
        let locations = [(&s, 0), (&other, 0), (&s, 1)];
        assert_eq!(plan(Policy::Segment, &locations, &files)?, vec![1, 1, 1]);
        assert_eq!(plan(Policy::Packed, &locations, &files)?, vec![3]);
        assert!(compare(dir.path(), &locations[..2], &files, "", false).is_err());
        assert!(compare(dir.path(), &[(&s, 0), (&s, 1), (&s, 3)], &files, "", false).is_err());
        assert!(compare(dir.path(), &[(&s, 0), (&s, 2), (&s, 1)], &files, "", true).is_err());
        Ok(())
    }
}
