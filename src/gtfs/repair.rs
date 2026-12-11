//! Repairs of known defects of the published archive, and the ZIP rewriting they share with enrichment.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

use zip::write::SimpleFileOptions;
use zip::{ZipArchive, ZipWriter};

use crate::util::{parse_csv_line, Result};

pub(crate) type Archive = ZipArchive<BufReader<File>>;
pub(crate) type Writer = ZipWriter<BufWriter<File>>;

const PATHWAY_COLUMNS: [&str; 12] = [
    "pathway_id", "from_stop_id", "to_stop_id", "pathway_mode", "is_bidirectional", "length",
    "traversal_time", "stair_count", "max_slope", "min_width", "signposted_as", "reversed_signposted_as",
];

pub(crate) fn open(path: &Path) -> Result<Archive> {
    Ok(ZipArchive::new(BufReader::new(File::open(path)?))?)
}

/// The text of an entry, `None` when the archive has none of that name.
pub(crate) fn read_entry(archive: &mut Archive, name: &str) -> Result<Option<String>> {
    let mut entry = match archive.by_name(name) {
        Ok(entry) => entry,
        Err(zip::result::ZipError::FileNotFound) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let mut text = String::new();
    entry.read_to_string(&mut text)?;
    Ok(Some(text))
}

pub(crate) fn start_entry(writer: &mut Writer, name: &str) -> Result<()> {
    writer.start_file(name, SimpleFileOptions::default())?;
    Ok(())
}

/// Writes `target` as `source` minus the entries named in `replaced` (copied without
/// recompression), then lets `add` append the new ones. `target` may be `source`.
pub(crate) fn rewrite_zip(
    source: &Path,
    target: &Path,
    replaced: &[&str],
    add: impl FnOnce(&mut Writer) -> Result<()>,
) -> Result<()> {
    let mut name = target.file_name().unwrap_or_default().to_os_string();
    name.push(".part");
    let part: PathBuf = target.with_file_name(name);
    let result = (|| -> Result<()> {
        let mut archive = open(source)?;
        let mut writer = ZipWriter::new(BufWriter::new(File::create(&part)?));
        for index in 0..archive.len() {
            let entry = archive.by_index_raw(index)?;
            if !replaced.contains(&entry.name()?.as_ref()) {
                writer.raw_copy_file(entry)?;
            }
        }
        add(&mut writer)?;
        writer.finish()?.flush()?;
        Ok(())
    })();
    match result {
        Ok(()) => Ok(fs::rename(&part, target)?),
        Err(error) => {
            let _ = fs::remove_file(&part);
            Err(error)
        }
    }
}

/// The repaired `pathways.txt`, `None` when it is already consistent.
fn repaired_pathways(text: &str) -> Option<String> {
    let mut lines = text.lines();
    let header_columns = parse_csv_line(lines.next()?).len();
    let rows: Vec<(&str, usize)> = lines
        .filter(|l| !l.trim().is_empty())
        .map(|l| (l, parse_csv_line(l).len()))
        .collect();
    let columns = rows.iter().map(|r| r.1).max()?;
    if header_columns == columns && rows.iter().all(|r| r.1 == columns) {
        return None;
    }
    let header: Vec<String> = (0..columns)
        .map(|i| PATHWAY_COLUMNS.get(i).map_or_else(|| format!("extra_{i}"), |c| (*c).to_owned()))
        .collect();
    let mut result = header.join(",");
    result.push('\n');
    for (line, count) in rows {
        result.push_str(line);
        result.extend(std::iter::repeat_n(',', columns - count));
        result.push('\n');
    }
    Some(result)
}

pub fn repair_pathways(zip_path: &Path) -> Result<()> {
    let Some(repaired) = read_entry(&mut open(zip_path)?, "pathways.txt")?.as_deref().and_then(repaired_pathways)
    else {
        return Ok(());
    };
    tracing::info!("Repairing pathways.txt columns");
    rewrite_zip(zip_path, zip_path, &["pathways.txt"], |writer| {
        start_entry(writer, "pathways.txt")?;
        writer.write_all(repaired.as_bytes())?;
        Ok(())
    })
}

struct StopTimeColumns {
    trip: usize,
    arrival: usize,
    departure: usize,
}

impl StopTimeColumns {
    fn find(headers: &csv::ByteRecord) -> Option<Self> {
        let position = |name: &str| {
            headers.iter().position(|h| h.strip_prefix(b"\xef\xbb\xbf").unwrap_or(h).trim_ascii() == name.as_bytes())
        };
        Some(StopTimeColumns {
            trip: position("trip_id")?,
            arrival: position("arrival_time")?,
            departure: position("departure_time")?,
        })
    }
}

fn csv_reader<R: Read>(input: R) -> csv::Reader<R> {
    csv::ReaderBuilder::new().flexible(true).from_reader(input)
}

/// Row numbers of the trips ending without any time, with the time to give them: one minute per
/// untimed stop after the last known one. Rows of a trip are contiguous.
fn missing_final_times(input: impl Read) -> Result<HashMap<u64, String>> {
    let mut reader = csv_reader(input);
    let Some(columns) = StopTimeColumns::find(reader.byte_headers()?) else {
        return Ok(HashMap::new());
    };
    let mut fixes = HashMap::new();
    let mut record = csv::ByteRecord::new();
    let mut trip: Vec<u8> = Vec::new();
    let (mut last_known, mut untimed, mut row) = (None::<i32>, 0i32, 0u64);
    let mut close = |last_known: Option<i32>, untimed: i32, row: u64| {
        if let (Some(last), true) = (last_known, untimed > 0) {
            let time = last + 60 * untimed;
            fixes.insert(row - 1, format!("{:02}:{:02}:{:02}", time / 3600, time / 60 % 60, time % 60));
        }
    };
    while reader.read_byte_record(&mut record)? {
        let id = record.get(columns.trip).unwrap_or_default();
        if id != trip.as_slice() {
            close(last_known, untimed, row);
            trip.clear();
            trip.extend_from_slice(id);
            (last_known, untimed) = (None, 0);
        }
        let time = [columns.departure, columns.arrival]
            .iter()
            .filter_map(|&i| std::str::from_utf8(record.get(i)?).ok())
            .map(super::parse_gtfs_time)
            .find(|&t| t != super::NO_TIME);
        match time {
            Some(time) => (last_known, untimed) = (Some(time), 0),
            None => untimed += 1,
        }
        row += 1;
    }
    close(last_known, untimed, row);
    Ok(fixes)
}

fn write_final_times(input: impl Read, output: impl Write, fixes: &HashMap<u64, String>) -> Result<()> {
    let mut reader = csv_reader(input);
    let headers = reader.byte_headers()?.clone();
    let columns = StopTimeColumns::find(&headers).ok_or("stop_times.txt lacks columns")?;
    let mut writer = csv::WriterBuilder::new().flexible(true).from_writer(output);
    writer.write_byte_record(&headers)?;
    let mut record = csv::ByteRecord::new();
    let mut row = 0u64;
    while reader.read_byte_record(&mut record)? {
        match fixes.get(&row) {
            Some(time) => {
                let width = record.len().max(columns.arrival + 1).max(columns.departure + 1);
                for i in 0..width {
                    if i == columns.arrival || i == columns.departure {
                        writer.write_field(time)?;
                    } else {
                        writer.write_field(record.get(i).unwrap_or_default())?;
                    }
                }
                writer.write_record(None::<&[u8]>)?;
            }
            None => writer.write_byte_record(&record)?,
        }
        row += 1;
    }
    writer.flush()?;
    Ok(())
}

pub fn repair_stop_times(zip_path: &Path) -> Result<()> {
    let fixes = missing_final_times(open(zip_path)?.by_name("stop_times.txt")?)?;
    if fixes.is_empty() {
        return Ok(());
    }
    tracing::info!("Completing the final time of {} trip(s) in stop_times.txt", fixes.len());
    let mut source = open(zip_path)?;
    rewrite_zip(zip_path, zip_path, &["stop_times.txt"], |writer| {
        start_entry(writer, "stop_times.txt")?;
        write_final_times(source.by_name("stop_times.txt")?, writer, &fixes)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gtfs::fixture::write_zip;

    fn entry(path: &Path, name: &str) -> String {
        read_entry(&mut open(path).unwrap(), name).unwrap().unwrap()
    }

    #[test]
    fn a_short_pathways_header_and_short_rows_are_padded() {
        let path = write_zip(&[("pathways.txt", "pathway_id,from_stop_id\na,b,c,1\nd,e\n"), ("other.txt", "kept\n")]);
        repair_pathways(&path).unwrap();
        assert_eq!(entry(&path, "pathways.txt"), "pathway_id,from_stop_id,to_stop_id,pathway_mode\na,b,c,1\nd,e,,\n");
        assert_eq!(entry(&path, "other.txt"), "kept\n");
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn untimed_last_stops_follow_the_last_known_time() {
        let path = write_zip(&[(
            "stop_times.txt",
            "trip_id,arrival_time,departure_time,stop_id\nA,23:59:00,23:59:30,1\nA,,,2\nA,,,3\n\
             B,,,1\nB,08:00:00,08:00:00,2\nC,,,1\n",
        )]);
        repair_stop_times(&path).unwrap();
        assert_eq!(
            entry(&path, "stop_times.txt"),
            "trip_id,arrival_time,departure_time,stop_id\nA,23:59:00,23:59:30,1\nA,,,2\nA,24:01:30,24:01:30,3\n\
             B,,,1\nB,08:00:00,08:00:00,2\nC,,,1\n"
        );
        fs::remove_file(path).unwrap();
    }
}
