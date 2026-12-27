//! A `GET ?partNumber=N` miss whose part begins a listing of the same version (part 1 of an
//! object a GET cached whole) writes no second copy of the part: the client gets the origin's
//! `206` unchanged, the part's layout entry is recorded, no `{key}_{s}-{e}.bin` is published,
//! and the next read of the part is a hit. A part that begins further into the listing (part 2)
//! is stored as its own range, because a range file is decoded from its first byte.
#[path = "common/proxy_rig.rs"]
mod proxy_rig;
use bytes::Bytes;
use proxy_rig::{Rig, RigOptions, AUTH};
use std::path::{Path, PathBuf};
use std::time::Duration;
/// Every file under `ranges/` named for the extent `start..=end`, published or not.
fn extent_files(cache_dir: &Path, start: u64, end: u64) -> Vec<PathBuf> {
    let needle = format!("_{start}-{end}.");
    let mut found = Vec::new();
    let mut stack = vec![cache_dir.join("ranges")];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.contains(&needle))
            {
                found.push(path);
            }
        }
    }
    found
}
/// What a part GET over an object cached whole left behind.
struct PartOutcome {
    start: u64,
    end: u64,
    whole_end: u64,
    files: Vec<PathBuf>,
    listed: Vec<(u64, u64)>,
}
/// Cache an 8192-byte, two-part object whole, GET `?partNumber=part` (a miss the origin
/// answers), and check the second GET of the part is a hit with the part's bytes. With
/// `drop_whole_file`, the whole object's range file is removed before that second GET.
async fn part_get_over_a_cached_object(
    path: &str,
    part: u32,
    drop_whole_file: bool,
) -> PartOutcome {
    let rig = Rig::new(RigOptions::default()).await;
    let n = 8192usize;
    let object = rig.seed_object(path, n).await;
    let half = n / 2;
    let (start, end) = if part == 1 {
        (0u64, half as u64 - 1)
    } else {
        (half as u64, n as u64 - 1)
    };
    let whole_end = n as u64 - 1;
    let part_bytes = object.slice(start as usize..=end as usize);
    rig.wait_listed(path, 0, whole_end).await;
    let auth = [("authorization", AUTH.to_string())];
    let part_path = format!("{path}?partNumber={part}");
    let before = rig.mock.hits(path);
    let (status, headers, body) = rig
        .send_to_host(&rig.mock_host, "GET", &part_path, &auth, Bytes::new())
        .await;
    let content_range = headers
        .get("content-range")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    assert_eq!(
        (
            rig.mock.hits(path) - before,
            status.as_u16(),
            body == part_bytes,
            content_range,
        ),
        (1, 206, true, Some(format!("bytes {start}-{end}/{n}"))),
        "PRECONDITION: (origin requests for the first part GET, status, the bytes are part \
         {part}'s, Content-Range)"
    );
    rig.wait_entry(path, "the part's part_ranges entry was not recorded", |m| {
        m.is_some_and(|m| m.object_metadata.part_ranges.get(&part) == Some(&(start, end)))
    })
    .await;
    // Five consolidation cycles, so a pending `Add` of a published part is folded.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let entry = rig.entry(path).await.expect("the .meta");
    let mut listed: Vec<(u64, u64)> = entry.ranges.iter().map(|r| (r.start, r.end)).collect();
    listed.sort_unstable();
    let files = extent_files(rig.dir.path(), start, end);
    if drop_whole_file {
        let whole = extent_files(rig.dir.path(), 0, whole_end);
        assert!(
            !whole.is_empty(),
            "PRECONDITION: the whole object's range file exists"
        );
        for file in &whole {
            std::fs::remove_file(file).expect("remove the whole object's range file");
        }
    }
    rig.cache_manager
        .invalidate_metadata_cache(&Rig::cache_key(path))
        .await;
    let before = rig.mock.hits(path);
    let (status, _, again) = rig
        .send_to_host(&rig.mock_host, "GET", &part_path, &auth, Bytes::new())
        .await;
    assert_eq!(
        (
            rig.mock.hits(path) - before,
            status.as_u16(),
            again == part_bytes,
        ),
        (0, 206, true),
        "(origin requests for the second GET of part {part}, status, the bytes are its own)"
    );
    PartOutcome {
        start,
        end,
        whole_end,
        files,
        listed,
    }
}
/// Part 1 begins the whole object's listing, so its bytes are the first bytes of that file and
/// no copy is written. Vacuity: `0-4095` lies inside `0-8191`, both are the mock's one ETag, and
/// the second read's hit cannot come from the part's own file, because none exists.
#[tokio::test]
async fn a_part_that_begins_a_cached_object_is_recorded_and_not_written_again() {
    let o = part_get_over_a_cached_object("/bucket/part-begins-whole", 1, false).await;
    assert!(
        o.files.is_empty() && o.listed == vec![(0, o.whole_end)],
        "A SECOND COPY OF PART 1 WAS WRITTEN: files {:?}, listings {:?}",
        o.files,
        o.listed
    );
}
/// Part 2 begins halfway into the whole object's listing. Served from that listing, every hit
/// would decode the file from byte 0, so the part is stored as its own range, and a hit reads
/// that range: the whole object's file is removed before the second GET, which is still a hit.
///
/// RED SIDE: with the copy skipped whenever a listing contains the part's extent, no
/// `{key}_4096-8191.bin` is written and the `.meta` lists only `0-8191`. With the lookup
/// taking the first listing that covers the part (`0-8191`), the second GET finds that file
/// gone and goes to the origin.
#[tokio::test]
async fn a_part_inside_a_cached_object_is_stored_as_its_own_range() {
    let o = part_get_over_a_cached_object("/bucket/part-inside-whole", 2, true).await;
    assert!(
        o.files.len() == 1 && o.listed == vec![(0, o.whole_end), (o.start, o.end)],
        "PART 2 WAS NOT STORED AS ITS OWN RANGE: files {:?}, listings {:?}",
        o.files,
        o.listed
    );
}
