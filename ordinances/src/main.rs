//! Compile cached law.go.kr ordinance XML into a bare Git repository.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use clap::Parser;
use git_writer::{
    BareRepoWriter, GitTimestampKst, PreparedBlob, RepoPathBuf, escape_accidental_markdown_links,
    hex, precompute_blob,
};
use quick_xml::Reader;
use quick_xml::events::Event;
use serde::Serialize;
use time::{Date, Month, PrimitiveDateTime, Time as CivilTime, UtcOffset};
use unicode_normalization::UnicodeNormalization;

const REPOSITORY_README: &[u8] = include_bytes!("../assets/README.md");

/// Command-line interface.
#[derive(Debug, Parser)]
#[command(name = "ordinance-kr-compiler")]
#[command(about = "Compile cached law.go.kr ordinance XML into a fresh bare Git repository")]
struct Cli {
    /// Path to the existing `.cache/ordinance/` directory.
    cache_dir: PathBuf,
    /// Output bare repository path.
    #[arg(short = 'o', long = "output", default_value = "output.git")]
    output: PathBuf,
    /// Pre-flight validation only: scan cache, emit JSON report, skip repo writes.
    #[arg(long, conflicts_with = "tree")]
    validate: bool,
    /// Emit build manifest JSON to this path. Default: no manifest.
    #[arg(long)]
    manifest: Option<PathBuf>,
    /// Limit input files for probe runs.
    #[arg(long)]
    limit: Option<usize>,
    /// Write a Markdown tree directory instead of a bare Git repository.
    #[arg(long)]
    tree: bool,
    /// Backward-compatible no-op: bare repository output is now the default.
    #[arg(long = "bare", hide = true, conflicts_with = "tree")]
    _bare: bool,
}

/// Minimal build manifest shared by non-law compilers.
#[derive(Debug, Serialize)]
struct BuildManifest {
    /// Manifest schema version.
    schema_version: u8,
    /// Final HEAD commit SHA, or an empty string in validate mode.
    head_commit_sha: String,
    /// Number of rendered entries.
    entries_total: usize,
}

/// Pre-flight validation report.
#[derive(Debug, Serialize)]
struct ValidationReport {
    /// Report schema version.
    schema_version: u8,
    /// Number of XML files under the input cache directory.
    total_xml: usize,
    /// Number of entries that can be rendered.
    entries_total: usize,
}

/// Parsed ordinance data.
#[derive(Debug, Clone)]
struct Ordinance {
    /// 자치법규ID.
    id: String,
    /// 자치법규일련번호.
    serial: String,
    /// 자치법규명.
    name: String,
    /// 자치법규종류.
    ordinance_type: String,
    /// 지자체기관명.
    jurisdiction: String,
    /// 공포일자 raw.
    prom_date_raw: String,
    /// 공포번호.
    prom_no: String,
    /// 시행일자 raw.
    effective_date_raw: String,
    /// 제개정구분.
    amendment: String,
    /// 자치법규분야.
    field: String,
    /// 담당부서.
    department: String,
    /// Body text.
    body: String,
    /// Parsed article-like units.
    articles: Vec<Article>,
    source_errors: Vec<String>,
    source_fields: Vec<(String, String)>,
    /// Addenda text blocks.
    addenda: Vec<String>,
    /// Attachment links parsed from 별표 blocks.
    attachments: Vec<Attachment>,
}

impl Ordinance {
    fn is_repeal(&self) -> bool {
        self.amendment.contains("폐지")
    }
}

/// Parsed ordinance article unit.
#[derive(Debug, Clone)]
struct Article {
    no: String,
    branch_no: String,
    kind: String,
    title: String,
    content: String,
}

/// Parsed ordinance 별표 attachment link.
#[derive(Debug, Clone)]
struct Attachment {
    bylaw_no: String,
    branch_no: String,
    kind: String,
    title: String,
    file_type: String,
    file_link: String,
}

/// 2026-03-30 12:00:00 KST (UTC+9) = 2026-03-30 03:00:00 UTC.
const INITIAL_COMMIT_EPOCH: i64 = 1_774_839_600;

/// Entry point.
fn main() -> Result<()> {
    run(Cli::parse())
}

/// Executes the requested compiler mode.
fn run(cli: Cli) -> Result<()> {
    if cli.validate {
        validate_cache(&cli.cache_dir, cli.limit, cli.manifest.as_deref())
    } else if cli.tree {
        if let Some(path) = &cli.manifest {
            anyhow::bail!(
                "--manifest is only supported for bare repository builds or --validate: {}",
                path.display()
            );
        }
        compile_dir(&cli.cache_dir, &cli.output, cli.limit)
    } else {
        compile_bare_repo_with_manifest(
            &cli.cache_dir,
            &cli.output,
            cli.limit,
            cli.manifest.as_deref(),
        )
    }
}

/// Compile XML directly into a bare Git repository.
#[cfg(test)]
fn compile_bare_repo(cache_dir: &Path, output: &Path, limit: Option<usize>) -> Result<()> {
    compile_bare_repo_with_manifest(cache_dir, output, limit, None)
}

/// Compile XML directly into a bare Git repository, optionally writing a manifest.
fn compile_bare_repo_with_manifest(
    cache_dir: &Path,
    output: &Path,
    limit: Option<usize>,
    manifest: Option<&Path>,
) -> Result<()> {
    let entries = render_ordinance_entries(cache_dir, limit)?;
    if entries.is_empty() {
        anyhow::bail!(
            "no valid ordinance XML files found under {}",
            cache_dir.display()
        );
    }

    let mut repo = BareRepoWriter::create(output)?;
    repo.commit_static(
        &RepoPathBuf::root_file("README.md"),
        REPOSITORY_README,
        "initial commit",
        INITIAL_COMMIT_EPOCH,
    )?;
    for entry in &entries {
        if entry.delete_only {
            let deletions = entry
                .previous_path
                .iter()
                .map(RepoPathBuf::file)
                .collect::<Vec<_>>();
            repo.commit_bot_deletions(
                &deletions,
                &entry.message,
                GitTimestampKst::from_epoch(entry.timestamp),
            )?;
            continue;
        }
        let (blob_sha, compressed_blob) = precompute_blob(&entry.content);
        if let Some(previous_path) = &entry.previous_path {
            repo.commit_bot_file_with_deletions(
                &RepoPathBuf::file(&entry.path),
                PreparedBlob::from_parts(&entry.content, blob_sha, &compressed_blob),
                &[RepoPathBuf::file(previous_path)],
                &entry.message,
                GitTimestampKst::from_epoch(entry.timestamp),
            )?;
        } else {
            repo.commit_bot_file(
                &RepoPathBuf::file(&entry.path),
                &entry.content,
                blob_sha,
                &compressed_blob,
                &entry.message,
                GitTimestampKst::from_epoch(entry.timestamp),
            )?;
        }
    }
    let head_sha = repo.finish()?;
    if let Some(path) = manifest {
        write_manifest(
            path,
            &BuildManifest {
                schema_version: 1,
                head_commit_sha: hex(&head_sha),
                entries_total: entries.len(),
            },
        )?;
    }
    eprintln!("committed {} ordinance revisions", entries.len());
    Ok(())
}

/// Scans input cache and emits a JSON validation report without writing output.
fn validate_cache(cache_dir: &Path, limit: Option<usize>, manifest: Option<&Path>) -> Result<()> {
    let total_xml = read_xml_files(cache_dir)?.len();
    let entries = render_ordinance_entries(cache_dir, limit)?;
    let report = ValidationReport {
        schema_version: 1,
        total_xml,
        entries_total: entries.len(),
    };
    let json = serde_json::to_string_pretty(&report)
        .context("failed to serialize validation report as JSON")?;
    println!("{json}");
    if let Some(path) = manifest {
        write_manifest(
            path,
            &BuildManifest {
                schema_version: 1,
                head_commit_sha: String::new(),
                entries_total: entries.len(),
            },
        )?;
    }
    Ok(())
}

/// Writes a pretty-printed manifest JSON payload.
fn write_manifest(path: &Path, manifest: &BuildManifest) -> Result<()> {
    let json = serde_json::to_string_pretty(manifest)
        .context("failed to serialize build manifest as JSON")?;
    fs::write(path, json).with_context(|| format!("failed to write manifest to {}", path.display()))
}

#[derive(Debug)]
struct ImportEntry {
    path: String,
    previous_path: Option<String>,
    identity: String,
    delete_only: bool,
    content: Vec<u8>,
    message: String,
    timestamp: i64,
    sort_date: String,
    sort_id: u64,
}

type PathRegistry = BTreeMap<String, String>;

fn render_ordinance_entries(cache_dir: &Path, limit: Option<usize>) -> Result<Vec<ImportEntry>> {
    let mut files = read_xml_files(cache_dir)?;
    if let Some(limit) = limit {
        files.truncate(limit);
    }
    let mut candidates: BTreeMap<String, (u8, Ordinance)> = BTreeMap::new();
    let mut skipped = 0usize;
    for path in files {
        let raw = fs::read(&path).with_context(|| format!("failed to read {}", path.display()))?;
        let ordinance = parse_ordinance(
            &raw,
            path.file_stem().and_then(|s| s.to_str()).unwrap_or(""),
        )
        .with_context(|| format!("failed to parse ordinance XML {}", path.display()))?;
        let cache_key = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        if path.parent() == Some(&cache_dir.join("history")) {
            anyhow::ensure!(
                ordinance.serial == cache_key,
                "history cache key {cache_key} returned invalid 자치법규일련번호={}",
                if ordinance.serial.is_empty() {
                    "<missing>"
                } else {
                    &ordinance.serial
                }
            );
        }
        if !matches!(
            ordinance.ordinance_type.as_str(),
            "조례" | "규칙" | "훈령" | "예규" | "고시" | "의회규칙"
        ) {
            skipped += 1;
            continue;
        }
        let serial_key = if ordinance.serial.is_empty() {
            format!("path:{}", path.display())
        } else {
            ordinance.serial.clone()
        };
        let priority = if path.parent() == Some(&cache_dir.join("history")) {
            2
        } else if cache_key == ordinance.serial {
            1
        } else {
            0
        };
        if let Some((_, previous)) = candidates.get(&serial_key)
            && previous.id != ordinance.id
        {
            anyhow::bail!(
                "duplicate 자치법규일련번호 {}: {} != {}",
                ordinance.serial,
                previous.id,
                ordinance.id
            );
        }
        if candidates
            .get(&serial_key)
            .is_none_or(|(previous_priority, _)| priority >= *previous_priority)
        {
            candidates.insert(serial_key, (priority, ordinance));
        }
    }

    let mut registry = PathRegistry::new();
    let mut entries = Vec::with_capacity(candidates.len());
    for (_, (_, ordinance)) in candidates {
        let rel = ordinance_path(&ordinance, &mut registry);
        entries.push(ImportEntry {
            path: rel.to_string_lossy().replace('\\', "/"),
            previous_path: None,
            identity: ordinance.id.clone(),
            delete_only: ordinance.is_repeal(),
            content: render_markdown(&ordinance).into_bytes(),
            message: ordinance_commit_message(&ordinance),
            timestamp: commit_timestamp(&ordinance.prom_date_raw)?,
            sort_date: compact_sort_date(&ordinance.prom_date_raw),
            sort_id: ordinance.serial.parse::<u64>().unwrap_or(u64::MAX),
        });
    }
    entries.sort_by(|a, b| {
        a.sort_date
            .cmp(&b.sort_date)
            .then_with(|| a.sort_id.cmp(&b.sort_id))
            .then_with(|| a.path.cmp(&b.path))
    });
    assign_previous_paths(&mut entries);
    eprintln!(
        "prepared {} ordinance markdown files; skipped {skipped}",
        entries.len()
    );
    Ok(entries)
}

fn assign_previous_paths(entries: &mut [ImportEntry]) {
    let mut latest_paths = BTreeMap::new();
    for entry in entries {
        if entry.delete_only {
            entry.previous_path = latest_paths.remove(&entry.identity);
        } else if let Some(previous_path) =
            latest_paths.insert(entry.identity.clone(), entry.path.clone())
            && previous_path != entry.path
        {
            entry.previous_path = Some(previous_path);
        }
    }
}

fn ordinance_commit_message(ordinance: &Ordinance) -> String {
    let mut message = format!(
        "{}: {} ({})\n\n자치법규ID: {}\n자치법규일련번호: {}",
        ordinance.ordinance_type,
        ordinance.name,
        ordinance.jurisdiction,
        ordinance.id,
        ordinance.serial
    );
    if ordinance.is_repeal() && !ordinance.source_errors.is_empty() {
        message.push_str("\n\n");
        message.push_str(&render_source_fields(&ordinance.source_fields));
    }
    message
}

fn compact_date_or_epoch(raw: &str) -> String {
    let digits = raw.replace(['.', '-'], "");
    if is_valid_compact_date(&digits) {
        if digits.as_str() < "19700101" {
            "19700101".to_string()
        } else {
            digits
        }
    } else {
        "19700101".to_string()
    }
}

fn compact_sort_date(raw: &str) -> String {
    let digits = raw.replace(['.', '-'], "");
    if is_valid_compact_date(&digits) {
        digits
    } else {
        "19700101".to_string()
    }
}

fn is_valid_compact_date(date: &str) -> bool {
    if date.len() != 8 || !date.bytes().all(|byte| byte.is_ascii_digit()) {
        return false;
    }
    let Ok(year) = date[0..4].parse::<i32>() else {
        return false;
    };
    let Ok(month_num) = date[4..6].parse::<u8>() else {
        return false;
    };
    let Ok(month) = Month::try_from(month_num) else {
        return false;
    };
    let Ok(day) = date[6..8].parse::<u8>() else {
        return false;
    };
    Date::from_calendar_date(year, month, day).is_ok()
}

fn commit_timestamp(raw: &str) -> Result<i64> {
    let date = compact_date_or_epoch(raw);
    let year = date[0..4].parse::<i32>()?;
    let month = Month::try_from(date[4..6].parse::<u8>()?)?;
    let day = date[6..8].parse::<u8>()?;
    let date = Date::from_calendar_date(year, month, day)?;
    let datetime = PrimitiveDateTime::new(date, CivilTime::from_hms(12, 0, 0)?);
    Ok(datetime
        .assume_offset(UtcOffset::from_hms(9, 0, 0)?)
        .unix_timestamp())
}

/// Compile every XML file under `cache_dir`.
fn compile_dir(cache_dir: &Path, output: &Path, limit: Option<usize>) -> Result<()> {
    let entries = render_ordinance_entries(cache_dir, limit)?;
    fs::create_dir_all(output).with_context(|| format!("failed to create {}", output.display()))?;
    fs::write(output.join("README.md"), REPOSITORY_README)?;
    for entry in &entries {
        if entry.delete_only {
            if let Some(previous_path) = &entry.previous_path {
                let previous = output.join(previous_path);
                if previous.exists() {
                    fs::remove_file(&previous)
                        .with_context(|| format!("failed to remove {}", previous.display()))?;
                }
            }
            continue;
        }
        if let Some(previous_path) = &entry.previous_path {
            let previous = output.join(previous_path);
            if previous.exists() {
                fs::remove_file(&previous)
                    .with_context(|| format!("failed to remove {}", previous.display()))?;
            }
        }
        let target = output.join(&entry.path);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&target, &entry.content)?;
    }
    eprintln!("written {} ordinance markdown files", entries.len());
    Ok(())
}

/// Return sorted XML files from the legacy root and serial-key history directory.
fn read_xml_files(cache_dir: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for dir in [cache_dir.to_path_buf(), cache_dir.join("history")] {
        if !dir.exists() {
            continue;
        }
        for entry in
            fs::read_dir(&dir).with_context(|| format!("failed to read {}", dir.display()))?
        {
            let path = entry?.path();
            if path.extension().and_then(|s| s.to_str()) == Some("xml") {
                files.push(path);
            }
        }
    }
    files.sort();
    Ok(files)
}

/// Parse a cached XML document.
fn parse_ordinance(raw: &[u8], fallback_id: &str) -> Result<Ordinance> {
    let repaired;
    let (raw, fields, recovered) = match tag_texts(raw) {
        Ok(fields) => (raw, fields, false),
        Err(error) => {
            repaired = recover_metadata(raw).context(error)?;
            let bytes = repaired.as_bytes();
            (bytes, tag_texts(bytes)?, true)
        }
    };
    let id = first(&fields, &["자치법규ID"])
        .unwrap_or(fallback_id)
        .to_string();
    let attachments = collect_attachments(raw)?;
    let articles = collect_articles(raw)?;
    if recovered {
        // Validate the decoded values. A digit can also be a character
        // reference or inside CDATA, as in a well-formed source document.
        for key in ["자치법규ID", "자치법규일련번호"] {
            anyhow::ensure!(
                first(&fields, &[key]).is_some_and(|s| s.bytes().all(|b| b.is_ascii_digit())),
                "invalid ordinance identity"
            );
        }
        anyhow::ensure!(
            first(&fields, &["제개정정보"]) == Some("폐지")
                || articles.iter().any(|a| !a.content.trim().is_empty()),
            "no usable articles in recovered XML"
        );
    }
    let source_errors = article_errors(&articles);
    let source_fields = if source_errors.is_empty() {
        Vec::new()
    } else {
        collect_source_fields(raw)?
    };
    Ok(Ordinance {
        id,
        serial: first(&fields, &["자치법규일련번호"])
            .unwrap_or("")
            .to_string(),
        name: text_value(first(&fields, &["자치법규명"]).unwrap_or("")),
        ordinance_type: normalize_type(first(&fields, &["자치법규종류"]).unwrap_or("")),
        jurisdiction: text_value(first(&fields, &["지자체기관명"]).unwrap_or("")),
        prom_date_raw: first(&fields, &["공포일자"]).unwrap_or("").to_string(),
        prom_no: first(&fields, &["공포번호"]).unwrap_or("").to_string(),
        effective_date_raw: first(&fields, &["시행일자"]).unwrap_or("").to_string(),
        amendment: text_value(
            first(&fields, &["제개정정보", "제개정구분명", "제개정구분"]).unwrap_or(""),
        ),
        field: text_value(first(&fields, &["자치법규분야명"]).unwrap_or("")),
        department: text_value(first(&fields, &["담당부서명"]).unwrap_or("")),
        body: collect_body(&fields, &["조문내용", "조내용", "본문", "내용"]),
        articles,
        source_errors,
        source_fields,
        addenda: fields.get("부칙내용").cloned().unwrap_or_default(),
        attachments,
    })
}

/// Mirror ordinances.detail_xml. A temporary child proves the location of
/// the defect, including when the same literal occurs in an article CDATA.
fn recover_metadata(raw: &[u8]) -> Result<String> {
    const MARKER: &str = "<_ordinance_xml_defect/>";
    const INFO: &str = "자치법규기본정보";
    let text = std::str::from_utf8(raw)?;
    anyhow::ensure!(
        !text.contains("_ordinance_xml_defect") && !text.contains("<!DOCTYPE"),
        "ambiguous XML defect"
    );
    let (marked, target, literal) = if text.contains('\0') {
        anyhow::ensure!(
            text.matches('\0').count() == 2 && text.contains("\0\0]]>"),
            "unexpected NUL"
        );
        (
            text.replace("\0\0]]>", &format!("]]>{MARKER}")),
            ["LawService", "개정문", "개정문내용"],
            "",
        )
    } else {
        // Find exactly one field-shaped match, then prove its actual XML
        // location below. A matching comment cannot justify a second edit.
        let mut matches = text.match_indices("<담당부서명>").filter_map(|(pos, tag)| {
            let start = pos + tag.len();
            let value = &text[start..];
            let left = value.find(['<', '>'])?;
            let tail = value[left..].strip_prefix("</br>")?;
            let right = tail.find(['<', '>'])?;
            (left > 0 && right > 0 && tail[right..].starts_with("</담당부서명>"))
                .then_some(start + left)
        });
        let pos = matches.next().context("missing department break")?;
        anyhow::ensure!(matches.next().is_none(), "ambiguous department break");
        let mut marked = text.to_owned();
        marked.replace_range(pos..pos + "</br>".len(), MARKER);
        (marked, ["LawService", INFO, "담당부서명"], "&lt;/br&gt;")
    };
    let mut reader = Reader::from_str(&marked);
    let mut path = Vec::<String>::new();
    let mut fields = 0;
    let mut info = 0;
    let mut cdata = false;
    let mut ids = [false; 2];
    let mut content = [false; 2];
    let mut index = 0;
    loop {
        let event = reader.read_event()?;
        let previous_cdata = cdata;
        cdata = matches!(event, Event::CData(_));
        match &event {
            Event::Empty(e) if path == target => {
                anyhow::ensure!(
                    e.name().as_ref() == b"_ordinance_xml_defect"
                        && (!literal.is_empty() || previous_cdata),
                    "unverified field boundary"
                );
                index = 1;
            }
            Event::Start(e) | Event::Empty(e) => {
                let empty = matches!(event, Event::Empty(_));
                let name = std::str::from_utf8(e.name().as_ref())?.to_string();
                anyhow::ensure!(
                    path != target
                        && !matches!(
                            path.last().map(String::as_str),
                            Some("조문내용" | "조내용" | "자치법규ID" | "자치법규일련번호")
                        ),
                    "unexpected child in text field"
                );
                if let Some(i) = ["자치법규ID", "자치법규일련번호"]
                    .iter()
                    .position(|k| *k == name)
                {
                    anyhow::ensure!(
                        !empty && !ids[i] && path == ["LawService", INFO],
                        "ambiguous ordinance identity"
                    );
                    ids[i] = true;
                }
                path.push(name);
                if path == target {
                    fields += 1;
                }
                if path == ["LawService", INFO] {
                    info += 1;
                }
                if empty {
                    path.pop();
                }
            }
            Event::Text(e) if path == target => content[index] |= !e.decode()?.trim().is_empty(),
            Event::CData(e) if path == target => content[index] |= !e.decode()?.trim().is_empty(),
            Event::GeneralRef(e) if path == target => {
                let encoded = format!("&{};", e.decode()?);
                content[index] |= !quick_xml::escape::unescape(&encoded)?.trim().is_empty();
            }
            Event::End(_) => {
                path.pop();
            }
            Event::Eof => break,
            _ => {}
        }
    }
    anyhow::ensure!(
        ids == [true, true]
            && info == 1
            && fields == 1
            && index == 1
            && content == [true, !literal.is_empty()],
        "unverified ordinance XML defect"
    );
    Ok(marked.replace(MARKER, literal))
}

/// Extract text values by tag.
fn tag_texts(raw: &[u8]) -> Result<BTreeMap<String, Vec<String>>> {
    anyhow::ensure!(
        !raw.iter()
            .any(|&b| b < b' ' && !matches!(b, b'\t' | b'\n' | b'\r')),
        "invalid control byte in ordinance XML"
    );
    let mut reader = Reader::from_reader(raw);
    reader.config_mut().trim_text(false);
    let mut stack: Vec<(String, String)> = Vec::new();
    let mut fields: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut root_seen = false;
    loop {
        match reader.read_event()? {
            Event::Start(event) => {
                if stack.is_empty() {
                    anyhow::ensure!(!root_seen, "multiple XML roots");
                    root_seen = true;
                }
                stack.push((
                    String::from_utf8_lossy(event.name().as_ref()).to_string(),
                    String::new(),
                ));
            }
            Event::Empty(_) if stack.is_empty() => {
                anyhow::ensure!(!root_seen, "multiple XML roots");
                root_seen = true;
            }
            Event::Text(text) => {
                if let Some((_, value)) = stack.last_mut() {
                    value.push_str(&text.decode()?);
                } else {
                    anyhow::ensure!(
                        text.as_ref()
                            .iter()
                            .all(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n')),
                        "text outside XML root"
                    );
                }
            }
            Event::CData(text) => {
                anyhow::ensure!(!stack.is_empty(), "CDATA outside XML root");
                if let Some((_, value)) = stack.last_mut() {
                    value.push_str(&text.decode()?);
                }
            }
            Event::GeneralRef(reference) => {
                anyhow::ensure!(!stack.is_empty(), "reference outside XML root");
                if let Some((_, value)) = stack.last_mut() {
                    let reference = reference.decode()?;
                    let encoded = format!("&{reference};");
                    value.push_str(&quick_xml::escape::unescape(&encoded)?);
                }
            }
            Event::End(_) => {
                if let Some((name, value)) = stack.pop()
                    && !value.trim().is_empty()
                {
                    fields.entry(name).or_default().push(value);
                }
            }
            Event::Eof => {
                anyhow::ensure!(root_seen && stack.is_empty(), "incomplete XML document");
                break;
            }
            _ => {}
        }
    }
    Ok(fields)
}

/// Return first available field.
fn first<'a>(fields: &'a BTreeMap<String, Vec<String>>, keys: &[&str]) -> Option<&'a str> {
    keys.iter()
        .find_map(|key| fields.get(*key).and_then(|v| v.first().map(String::as_str)))
}

/// Collect body-like fields.
fn collect_body(fields: &BTreeMap<String, Vec<String>>, keys: &[&str]) -> String {
    let mut parts = Vec::new();
    for key in keys {
        if let Some(values) = fields.get(*key) {
            parts.extend(values.iter().map(|v| nfc(v)));
        }
    }
    parts.join("\n\n")
}

/// Collect article fields within each `조문단위` or `조` node.
fn collect_articles(raw: &[u8]) -> Result<Vec<Article>> {
    let mut reader = Reader::from_reader(raw);
    reader.config_mut().trim_text(false);
    let mut article_tag = String::new();
    let mut article_depth = 0usize;
    let mut fields: Option<BTreeMap<String, String>> = None;
    let mut current_field = String::new();
    let mut current_text = String::new();
    let mut articles = Vec::new();

    loop {
        match reader.read_event()? {
            Event::Start(event) => {
                let name = String::from_utf8_lossy(event.name().as_ref()).to_string();
                if fields.is_none() && matches!(name.as_str(), "조문단위" | "조") {
                    article_tag = name;
                    article_depth = 1;
                    fields = Some(BTreeMap::new());
                } else if fields.is_some() {
                    article_depth += 1;
                    if article_depth == 2 && is_article_field(&name) {
                        current_field = name;
                        current_text.clear();
                    }
                }
            }
            Event::Empty(event) if fields.is_some() => {
                let name = String::from_utf8_lossy(event.name().as_ref()).to_string();
                if article_depth == 1
                    && is_article_field(&name)
                    && let Some(article_fields) = fields.as_mut()
                {
                    article_fields.entry(name).or_default();
                }
            }
            Event::Text(text) if !current_field.is_empty() => {
                current_text.push_str(&text.decode()?);
            }
            Event::CData(text) if !current_field.is_empty() => {
                current_text.push_str(&text.decode()?);
            }
            Event::GeneralRef(reference) if !current_field.is_empty() => {
                let reference = reference.decode()?;
                let encoded = format!("&{reference};");
                current_text.push_str(&quick_xml::escape::unescape(&encoded)?);
            }
            Event::End(event) if fields.is_some() => {
                let name = String::from_utf8_lossy(event.name().as_ref()).to_string();
                if article_depth == 2 && current_field == name {
                    if let Some(article_fields) = fields.as_mut() {
                        article_fields.insert(name.clone(), current_text.clone());
                    }
                    current_field.clear();
                    current_text.clear();
                }
                if article_depth == 1 && name == article_tag {
                    articles.push(article_from_fields(fields.take().unwrap_or_default()));
                    article_tag.clear();
                    article_depth = 0;
                } else {
                    article_depth = article_depth.saturating_sub(1);
                }
            }
            Event::Eof => break,
            _ => {}
        }
    }
    Ok(articles)
}

fn article_errors(articles: &[Article]) -> Vec<String> {
    let mut errors = Vec::new();
    let mut seen = BTreeSet::new();
    for article in articles {
        let mut label = format!("제{}조", article.no);
        if !article.branch_no.is_empty() {
            label.push_str(&format!("의{}", article.branch_no));
        }
        if article.kind != "전문"
            && let Some(remainder) = article.content.trim().strip_prefix(&label)
            && remainder.trim_start().starts_with(&label)
        {
            errors.push(format!("repeated ordinance article heading {label}"));
        }
        if article.kind != "전문"
            && !article.no.is_empty()
            && article.no != "0"
            && !seen.insert((&article.no, &article.branch_no))
        {
            errors.push(
                format!(
                    "duplicate ordinance article {} {}",
                    article.no, article.branch_no
                )
                .trim_end()
                .to_string(),
            );
        }
    }
    errors
}

fn collect_source_fields(raw: &[u8]) -> Result<Vec<(String, String)>> {
    let normalized = std::str::from_utf8(raw)?
        .replace("\r\n", "\n")
        .replace('\r', "\n");
    let mut reader = Reader::from_str(&normalized);
    reader.config_mut().trim_text(false);
    reader.config_mut().expand_empty_elements = true;
    let mut fields: Vec<(String, String)> = Vec::new();
    let mut stack: Vec<Option<usize>> = Vec::new();
    loop {
        match reader.read_event()? {
            Event::Start(event) => {
                let name = String::from_utf8_lossy(event.name().as_ref()).to_string();
                let index = if is_article_field(&name)
                    || matches!(name.as_str(), "부칙공포일자" | "부칙공포번호" | "부칙내용")
                {
                    fields.push((name, String::new()));
                    Some(fields.len() - 1)
                } else {
                    None
                };
                stack.push(index);
            }
            Event::End(_) => {
                stack.pop();
            }
            Event::Text(text) => {
                for index in stack.iter().flatten() {
                    fields[*index].1.push_str(&text.decode()?);
                }
            }
            Event::CData(text) => {
                for index in stack.iter().flatten() {
                    fields[*index].1.push_str(&text.decode()?);
                }
            }
            Event::GeneralRef(reference) => {
                let encoded = format!("&{};", reference.decode()?);
                let decoded = quick_xml::escape::unescape(&encoded)?;
                for index in stack.iter().flatten() {
                    fields[*index].1.push_str(&decoded);
                }
            }
            Event::Eof => break,
            _ => {}
        }
    }
    Ok(fields)
}

fn render_source_fields(fields: &[(String, String)]) -> String {
    let mut body = String::from(
        "> 원천 XML의 조문 구조에 오류가 있습니다. 아래는 원문 필드와 텍스트를 등장 순서대로 보존한 내용입니다. 조문 번호나 항의 소속을 수정하지 않았습니다.\n\n",
    );
    for (tag, text) in fields {
        let longest = text.split(|c| c != '`').map(str::len).max().unwrap_or(0);
        let fence = "`".repeat(3.max(longest + 1));
        body.push_str(&format!("{tag}\n\n{fence}text\n{text}\n{fence}\n\n"));
    }
    body.trim_end().to_string()
}

fn is_article_field(name: &str) -> bool {
    matches!(
        name,
        "조문번호" | "조문가지번호" | "조문여부" | "조문제목" | "조제목" | "조문내용" | "조내용"
    )
}

fn article_from_fields(fields: BTreeMap<String, String>) -> Article {
    let raw_no = article_field(&fields, &["조문번호"]);
    let raw_branch = article_field(&fields, &["조문가지번호"]);
    let (no, branch_no) = split_article_number(raw_no, raw_branch);
    let raw_kind = article_field(&fields, &["조문여부"]).trim();
    Article {
        no,
        branch_no,
        kind: match raw_kind.to_ascii_uppercase().as_str() {
            "Y" => "조문".to_string(),
            "N" => "전문".to_string(),
            _ => raw_kind.to_string(),
        },
        title: article_field(&fields, &["조문제목", "조제목"]).to_string(),
        content: article_field(&fields, &["조문내용", "조내용"]).to_string(),
    }
}

fn article_field<'a>(fields: &'a BTreeMap<String, String>, keys: &[&str]) -> &'a str {
    keys.iter()
        .find_map(|key| fields.get(*key).map(String::as_str))
        .unwrap_or("")
}

fn collect_attachments(raw: &[u8]) -> Result<Vec<Attachment>> {
    let mut reader = Reader::from_reader(raw);
    reader.config_mut().trim_text(true);
    let mut in_attachment = false;
    let mut current = String::new();
    let mut fields: BTreeMap<String, String> = BTreeMap::new();
    let mut attachments = Vec::new();
    loop {
        match reader.read_event()? {
            Event::Start(event) => {
                let name = String::from_utf8_lossy(event.name().as_ref()).to_string();
                if name == "별표단위" {
                    in_attachment = true;
                    fields.clear();
                    current.clear();
                } else if in_attachment {
                    current = name;
                }
            }
            Event::Text(text) if in_attachment && !current.is_empty() => {
                fields
                    .entry(current.clone())
                    .or_default()
                    .push_str(&text.decode()?);
            }
            Event::CData(text) if in_attachment && !current.is_empty() => {
                fields
                    .entry(current.clone())
                    .or_default()
                    .push_str(&text.decode()?);
            }
            Event::GeneralRef(reference) if in_attachment && !current.is_empty() => {
                let reference = reference.decode()?;
                let encoded = format!("&{reference};");
                fields
                    .entry(current.clone())
                    .or_default()
                    .push_str(&quick_xml::escape::unescape(&encoded)?);
            }
            Event::End(event) => {
                let name = String::from_utf8_lossy(event.name().as_ref()).to_string();
                if name == "별표단위" {
                    if let Some(attachment) = attachment_from_fields(&fields) {
                        attachments.push(attachment);
                    }
                    in_attachment = false;
                    current.clear();
                    fields.clear();
                } else if in_attachment {
                    current.clear();
                }
            }
            Event::Eof => break,
            _ => {}
        }
    }
    Ok(attachments)
}

fn attachment_from_fields(fields: &BTreeMap<String, String>) -> Option<Attachment> {
    let file_link = nfc(fields.get("별표첨부파일명")?).trim().to_string();
    if file_link.is_empty() {
        return None;
    }
    let kind = attachment_field(fields, "별표구분");
    Some(Attachment {
        bylaw_no: attachment_field(fields, "별표번호"),
        branch_no: attachment_field(fields, "별표가지번호"),
        kind: if kind.is_empty() {
            "별표".to_string()
        } else {
            kind
        },
        title: attachment_field(fields, "별표제목"),
        file_type: attachment_field(fields, "별표첨부파일구분").to_lowercase(),
        file_link,
    })
}

fn attachment_field(fields: &BTreeMap<String, String>, key: &str) -> String {
    fields
        .get(key)
        .map(|value| text_value(value))
        .unwrap_or_default()
}

fn normalize_article_number(value: &str) -> String {
    let raw = value.trim();
    if let Ok(number) = raw.parse::<usize>() {
        if number > 0 && number % 100 == 0 {
            return (number / 100).to_string();
        }
        return number.to_string();
    }
    raw.to_string()
}

fn split_article_number(value: &str, branch_value: &str) -> (String, String) {
    let raw = value.trim();
    let branch = normalize_number_component(branch_value);
    if raw.len() == 6 && raw.bytes().all(|byte| byte.is_ascii_digit()) {
        let number = raw[..4].parse::<usize>().unwrap_or_default().to_string();
        let encoded_branch = normalize_number_component(&raw[4..]);
        return (
            number,
            if branch.is_empty() {
                encoded_branch
            } else {
                branch
            },
        );
    }
    (normalize_article_number(raw), branch)
}

fn normalize_number_component(value: &str) -> String {
    let raw = value.trim();
    raw.parse::<usize>()
        .map(|number| {
            if number == 0 {
                String::new()
            } else {
                number.to_string()
            }
        })
        .unwrap_or_else(|_| raw.to_string())
}

/// Normalize ordinance type code to label.
fn normalize_type(value: &str) -> String {
    match value {
        "C0001" => "조례",
        "C0002" => "규칙",
        "C0003" => "훈령",
        "C0004" => "예규",
        "C0006" => "기타",
        "C0010" => "고시",
        "C0011" => "의회규칙",
        other => other,
    }
    .to_string()
}

/// NFC-normalize.
fn nfc(value: &str) -> String {
    value.nfc().collect::<String>()
}

fn text_value(value: &str) -> String {
    nfc(value).split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Safe path component.
fn safe_path_part(value: &str) -> String {
    safe_path_part_with_truncation_suffix(value, "")
}

fn safe_path_part_with_truncation_suffix(value: &str, suffix_on_truncate: &str) -> String {
    let mut text = sanitized_path_text(value);
    let mut suffix = if suffix_on_truncate.is_empty() {
        String::new()
    } else {
        let suffix_part = safe_path_part(suffix_on_truncate);
        if suffix_part == "_" {
            String::new()
        } else {
            format!("_{suffix_part}")
        }
    };
    while suffix.len() > 180 {
        suffix.pop();
    }
    trim_windows_path_tail(&mut suffix);
    if suffix == "_" {
        suffix.clear();
    }
    if !suffix.is_empty() && text.len() > 180 {
        let budget = 180usize.saturating_sub(suffix.len());
        while !text.is_empty() && text.len() > budget {
            text.pop();
        }
        trim_windows_path_tail(&mut text);
        text.push_str(&suffix);
    } else {
        while !text.is_empty() && text.len() > 180 {
            text.pop();
        }
        trim_windows_path_tail(&mut text);
    }
    if text.is_empty() {
        "_".to_string()
    } else if is_windows_reserved_path_part(&text) {
        format!("_{text}")
    } else {
        text
    }
}

fn sanitized_path_text(value: &str) -> String {
    let sanitized: String = text_value(value)
        .chars()
        .map(|ch| {
            if matches!(
                ch,
                '\\' | '/' | ':' | '\0' | '"' | '\'' | '<' | '>' | '|' | '?' | '*'
            ) || ch.is_control()
            {
                ' '
            } else {
                ch
            }
        })
        .collect();
    let mut text = sanitized.split_whitespace().collect::<Vec<_>>().join(" ");
    trim_windows_path_tail(&mut text);
    text
}

fn trim_windows_path_tail(text: &mut String) {
    while text.ends_with([' ', '.']) {
        text.pop();
    }
}

fn is_windows_reserved_path_part(value: &str) -> bool {
    let stem = value.split('.').next().unwrap_or(value);
    matches!(
        stem.to_ascii_uppercase().as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    )
}

/// Split jurisdiction into `(광역, 기초)`.
/// Strip a leading `(구)` marker, matching `^\s*\(\s*구\s*\)\s*` in
/// `legalize-pipeline/ordinances/jurisdictions.py`.
///
/// law.go.kr marks pre-reorganisation issuers this way (e.g. `(구)전라남도`
/// after the 전남·광주 merger); those ordinances belong to the old entity.
/// Without this they fall into `_미상/`, splitting one issuer across two roots.
/// Must stay equivalent to the Python side — a divergence puts the same
/// ordinance at different canonical paths in the two implementations.
fn strip_former_marker(text: &str) -> &str {
    let rest = text.trim_start();
    let Some(rest) = rest.strip_prefix('(') else {
        return text;
    };
    let Some(rest) = rest.trim_start().strip_prefix('구') else {
        return text;
    };
    let Some(rest) = rest.trim_start().strip_prefix(')') else {
        return text;
    };
    rest.trim_start()
}

fn split_jurisdiction(raw: &str) -> Result<(String, String)> {
    const GWANGYEOK: [&str; 19] = [
        "서울특별시",
        "부산광역시",
        "대구광역시",
        "인천광역시",
        "광주광역시",
        "대전광역시",
        "울산광역시",
        "세종특별자치시",
        "강원특별자치도",
        "전북특별자치도",
        "제주특별자치도",
        "전남광주통합특별시",
        "충청북도",
        "충청남도",
        "전라남도",
        "경상북도",
        "경상남도",
        "경기도",
        "충청광역연합",
    ];
    // Alias table must stay identical to HANJA_ALIAS in
    // legalize-pipeline/ordinances/jurisdictions.py — a missing entry sends the
    // same ordinance to `_미상/` here while Python files it correctly.
    let normalized = nfc(raw);
    let text = strip_former_marker(&normalized)
        .replace("서울特別市", "서울특별시")
        .replace("제주도교육청", "제주특별자치도교육청")
        .replace("강원도", "강원특별자치도")
        .replace("전라북도", "전북특별자치도")
        .replace("제주도", "제주특별자치도")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    for gwangyeok in GWANGYEOK {
        if let Some(rest) = text.strip_prefix(gwangyeok) {
            let rest = rest.trim();
            if rest.is_empty() {
                return Ok((gwangyeok.to_string(), "_본청".to_string()));
            }
            if rest.ends_with("교육청") {
                return Ok((gwangyeok.to_string(), "_교육청".to_string()));
            }
            return Ok((gwangyeok.to_string(), rest.to_string()));
        }
    }
    anyhow::bail!("unknown jurisdiction: {raw}")
}

/// Compute repository path.
fn ordinance_path(ordinance: &Ordinance, registry: &mut PathRegistry) -> PathBuf {
    let (gwangyeok, gicho) = split_jurisdiction(&ordinance.jurisdiction)
        .unwrap_or_else(|_| ("_미상".to_string(), safe_path_part(&ordinance.jurisdiction)));
    let gwangyeok = safe_path_part(&gwangyeok);
    let gicho = safe_path_part(&gicho);
    let ordinance_type = safe_path_part(&ordinance.ordinance_type);
    let name = safe_path_part_with_truncation_suffix(&ordinance.name, &ordinance.id);
    let base = format!("{gwangyeok}/{gicho}/{ordinance_type}/{name}/본문.md");
    if claim_path(registry, &base, &ordinance.id) {
        return PathBuf::from(base);
    }
    let candidates = [
        safe_path_part(&ordinance.prom_no),
        safe_path_part(&ordinance.id),
        safe_path_part(&format!("{}_{}", ordinance.prom_no, ordinance.id)),
    ];
    for suffix in candidates {
        let suffixed = format!("{gwangyeok}/{gicho}/{ordinance_type}/{name}_{suffix}/본문.md");
        if claim_path(registry, &suffixed, &ordinance.id) {
            return PathBuf::from(suffixed);
        }
    }
    let mut idx = 2usize;
    loop {
        let suffixed = format!(
            "{gwangyeok}/{gicho}/{ordinance_type}/{name}_{}_{idx}/본문.md",
            ordinance.id
        );
        if claim_path(registry, &suffixed, &ordinance.id) {
            return PathBuf::from(suffixed);
        }
        idx += 1;
    }
}

fn claim_path(registry: &mut PathRegistry, path: &str, identity: &str) -> bool {
    match registry.get(path) {
        None => {
            registry.insert(path.to_string(), identity.to_string());
            true
        }
        Some(existing) if existing == identity => true,
        Some(_) => false,
    }
}

/// Convert compact dates to ISO dates.
fn format_date(raw: &str) -> String {
    let digits = raw.trim().replace(['.', '-'], "");
    if is_valid_compact_date(&digits) {
        format!("{}-{}-{}", &digits[..4], &digits[4..6], &digits[6..8])
    } else {
        raw.to_string()
    }
}

fn promulgation_date(raw: &str) -> (String, bool) {
    if is_epoch_clamped(raw) {
        ("1970-01-01".to_string(), true)
    } else {
        (format_date(raw), false)
    }
}

fn is_epoch_clamped(raw: &str) -> bool {
    let digits = raw.trim().replace(['.', '-'], "");
    digits.len() == 8
        && digits.bytes().all(|byte| byte.is_ascii_digit())
        && (!is_valid_compact_date(&digits) || digits.as_str() < "19700101")
}

/// Render article Markdown compatible with the Python converter for flat
/// article bodies.
fn render_articles(articles: &[Article]) -> String {
    let mut parts = Vec::new();
    for article in articles {
        let normalized_content = normalize_article_dots(article.content.trim());
        let content = escape_accidental_markdown_links(&normalized_content);
        if article.title.is_empty()
            && let Some(structure_type) = structure_type(&content)
            && matches!(article.kind.as_str(), "전문" | "")
        {
            match structure_type {
                '편' => parts.push(format!("# {content}")),
                '장' => parts.push(format!("## {content}")),
                '절' => parts.push(format!("### {content}")),
                '관' => parts.push(format!("#### {content}")),
                '항' | '속' | '목' => parts.push(format!("**{content}**")),
                _ => unreachable!(),
            }
            continue;
        }
        if article.kind == "전문" {
            if !content.is_empty() {
                parts.push(content);
            }
            continue;
        }
        let title_suffix = if article.title.is_empty() {
            String::new()
        } else {
            format!(" ({})", article.title)
        };
        let branch_suffix = if article.branch_no.is_empty() {
            String::new()
        } else {
            format!("의{}", article.branch_no)
        };
        parts.push(format!(
            "##### 제{}조{}{}",
            article.no, branch_suffix, title_suffix
        ));
        let stripped =
            strip_article_prefix(&content, &article.no, &article.branch_no, &article.title);
        if !stripped.is_empty() {
            parts.push(stripped);
        }
    }
    parts.join("\n\n")
}

fn structure_type(content: &str) -> Option<char> {
    let mut seen_number = false;
    for character in content.strip_prefix('제')?.trim_start().chars() {
        if character.is_numeric() || "일이삼사오육칠팔구십".contains(character) {
            seen_number = true;
            continue;
        }
        if character == '의' || character.is_whitespace() {
            continue;
        }
        return (seen_number && "편장절관항속목".contains(character)).then_some(character);
    }
    None
}

fn normalize_article_dots(content: &str) -> String {
    content
        .chars()
        .map(|character| match character {
            '·' | '・' | '･' => 'ㆍ',
            other => other,
        })
        .collect()
}

fn strip_article_prefix(content: &str, _no: &str, _branch_no: &str, _title: &str) -> String {
    let Some(mut rest) = content.strip_prefix('제') else {
        return content.trim().to_string();
    };
    let number_len = rest
        .chars()
        .take_while(char::is_ascii_digit)
        .map(char::len_utf8)
        .sum::<usize>();
    if number_len == 0 {
        return content.trim().to_string();
    }
    rest = &rest[number_len..];
    let Some(after_article) = rest.strip_prefix('조') else {
        return content.trim().to_string();
    };
    rest = after_article;
    if let Some(after_branch_marker) = rest.strip_prefix('의') {
        let branch_len = after_branch_marker
            .chars()
            .take_while(char::is_ascii_digit)
            .map(char::len_utf8)
            .sum::<usize>();
        if branch_len > 0 {
            rest = &after_branch_marker[branch_len..];
        }
    }
    rest = rest.trim_start();
    if let Some(title_end) = rest.strip_prefix('(').and_then(|value| value.find(')')) {
        rest = &rest[title_end + 2..];
    }
    rest.trim().to_string()
}

fn public_source_url(ordinance: &Ordinance) -> String {
    let compact_name = ordinance.name.replace(' ', "");
    if compact_name.is_empty() {
        String::new()
    } else {
        format!("https://www.law.go.kr/자치법규/{compact_name}")
    }
}

fn render_attachments_yaml(attachments: &[Attachment]) -> String {
    if attachments.is_empty() {
        return "첨부파일: []\n".to_string();
    }
    let mut out = String::from("첨부파일:\n");
    for attachment in attachments {
        out.push_str(&format!(
            "  - 별표번호: {}\n    별표가지번호: {}\n    별표구분: {}\n",
            yaml_string(&attachment.bylaw_no),
            yaml_string(&attachment.branch_no),
            yaml_string(&attachment.kind),
        ));
        out.push_str(&yaml_wrapped_mapping_value(
            "    제목: ",
            "      ",
            &attachment.title,
        ));
        out.push_str(&format!(
            "    파일형식: {}\n    파일링크: {}\n",
            yaml_string(&attachment.file_type),
            yaml_string(&attachment.file_link),
        ));
    }
    out
}

fn yaml_wrapped_mapping_value(prefix: &str, continuation: &str, value: &str) -> String {
    let escaped = value.replace('\'', "''");
    let mut words = escaped.split(' ');
    let mut line = format!("{prefix}'{}", words.next().unwrap_or_default());
    let mut out = String::new();
    for word in words {
        if line.chars().count() > 80 {
            out.push_str(&line);
            out.push('\n');
            out.push_str(continuation);
            line = word.to_string();
        } else {
            line.push(' ');
            line.push_str(word);
        }
    }
    out.push_str(&line);
    out.push_str("'\n");
    out
}

/// Render Markdown.
fn render_markdown(ordinance: &Ordinance) -> String {
    let (gwangyeok, gicho) = split_jurisdiction(&ordinance.jurisdiction)
        .unwrap_or_else(|_| ("_미상".to_string(), safe_path_part(&ordinance.jurisdiction)));
    let articles = render_articles(&ordinance.articles);
    let mut body_text = if !articles.trim().is_empty() {
        articles
    } else {
        escape_accidental_markdown_links(ordinance.body.trim())
    };
    let mut rendered_addenda_heading = false;
    for addendum in &ordinance.addenda {
        let content = escape_accidental_markdown_links(addendum.trim());
        if !content.is_empty() {
            if !body_text.trim().is_empty() {
                body_text.push_str("\n\n");
            }
            if !rendered_addenda_heading {
                body_text.push_str("## 부칙\n\n");
                rendered_addenda_heading = true;
            }
            body_text.push_str(&content);
        }
    }
    if !ordinance.source_errors.is_empty() {
        body_text = render_source_fields(&ordinance.source_fields);
    }
    let body = if body_text.trim().is_empty() {
        "본문은 첨부파일 또는 원문을 참조하세요.".to_string()
    } else {
        body_text.trim().to_string()
    };
    let body_source = if body_text.trim().is_empty() {
        "parsing-failed"
    } else {
        "api-text"
    };
    let attachments_yaml = render_attachments_yaml(&ordinance.attachments);
    let (promulgation_date, promulgation_date_clamped) =
        promulgation_date(&ordinance.prom_date_raw);
    let mut frontmatter = String::from("---\n");
    for (key, value) in [
        ("자치법규ID", ordinance.id.as_str()),
        ("자치법규일련번호", ordinance.serial.as_str()),
        ("자치법규명", ordinance.name.as_str()),
        ("자치법규종류", ordinance.ordinance_type.as_str()),
        ("지자체기관명", ordinance.jurisdiction.as_str()),
    ] {
        frontmatter.push_str(&yaml_wrapped_mapping_value(
            &format!("{key}: "),
            "  ",
            value,
        ));
    }
    frontmatter.push_str("지자체구분:\n");
    frontmatter.push_str(&yaml_wrapped_mapping_value("  광역: ", "    ", &gwangyeok));
    frontmatter.push_str(&yaml_wrapped_mapping_value("  기초: ", "    ", &gicho));
    let promulgation_yaml = if is_valid_compact_date(&promulgation_date.replace('-', "")) {
        promulgation_date
    } else {
        yaml_string(&promulgation_date)
    };
    frontmatter.push_str(&format!("공포일자: {promulgation_yaml}\n"));
    for (key, value) in [
        ("공포번호", ordinance.prom_no.as_str()),
        (
            "시행일자",
            format_date(&ordinance.effective_date_raw).as_str(),
        ),
        ("제개정구분", ordinance.amendment.as_str()),
        ("자치법규분야", ordinance.field.as_str()),
        ("담당부서", ordinance.department.as_str()),
        ("본문출처", body_source),
        ("출처", public_source_url(ordinance).as_str()),
    ] {
        frontmatter.push_str(&yaml_wrapped_mapping_value(
            &format!("{key}: "),
            "  ",
            value,
        ));
    }
    frontmatter.push_str(&attachments_yaml);
    frontmatter.push_str(&format!("공포일자보정: {promulgation_date_clamped}\n"));
    frontmatter.push_str(&yaml_wrapped_mapping_value(
        "공포일자원문: ",
        "  ",
        &ordinance.prom_date_raw,
    ));
    if !ordinance.source_errors.is_empty() {
        frontmatter.push_str("원문오류:\n");
        for error in &ordinance.source_errors {
            frontmatter.push_str(&format!("  - {}\n", yaml_string(error)));
        }
    }
    format!("{frontmatter}---\n\n# {}\n\n{}\n", ordinance.name, body)
}

fn yaml_string(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use super::*;

    #[test]
    fn parses_code_type_and_jurisdiction() {
        let xml = "<Ordin><자치법규ID>2000111</자치법규ID><자치법규명>서울특별시 테스트 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240504</공포일자><조문내용>제1조 목적</조문내용></Ordin>";
        let ordinance = parse_ordinance(xml.as_bytes(), "2000111").unwrap();
        assert_eq!(ordinance.ordinance_type, "조례");
        assert!(render_markdown(&ordinance).contains("기초: '_본청'"));
        assert!(!render_markdown(&ordinance).contains("source_url:"));
    }

    #[test]
    fn path_registry_reuses_path_for_same_ordinance_id_revisions() {
        let first = parse_ordinance(
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규명>서울특별시 테스트 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포번호>100</공포번호></Ordin>".as_bytes(),
            "2000111",
        )
        .unwrap();
        let second = parse_ordinance(
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규명>서울특별시 테스트 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포번호>101</공포번호></Ordin>".as_bytes(),
            "2000111",
        )
        .unwrap();
        let other = parse_ordinance(
            "<Ordin><자치법규ID>2000222</자치법규ID><자치법규명>서울특별시 테스트 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포번호>102</공포번호></Ordin>".as_bytes(),
            "2000222",
        )
        .unwrap();
        let mut registry = PathRegistry::new();
        let base = PathBuf::from("서울특별시/_본청/조례/서울특별시 테스트 조례/본문.md");
        assert_eq!(ordinance_path(&first, &mut registry), base);
        assert_eq!(ordinance_path(&second, &mut registry), base);
        assert_eq!(
            ordinance_path(&other, &mut registry),
            PathBuf::from("서울특별시/_본청/조례/서울특별시 테스트 조례_102/본문.md")
        );
    }

    #[test]
    fn safe_path_part_uses_windows_safe_components() {
        assert_eq!(safe_path_part("테스트 조례."), "테스트 조례");
        assert_eq!(safe_path_part("NUL.txt"), "_NUL.txt");
        assert_eq!(safe_path_part("A|B?C*D"), "A B C D");
        assert_eq!(
            safe_path_part(&format!("{} {}", "가".repeat(59), "나")),
            "가".repeat(59)
        );
        let truncated = safe_path_part_with_truncation_suffix(&"가".repeat(70), "123");
        assert!(truncated.ends_with("_123"));
        assert!(truncated.len() <= 180);
    }

    #[test]
    fn ordinance_path_distinguishes_truncated_same_prefix_names() {
        let long_name = "가".repeat(70);
        let first = parse_ordinance(
            format!("<Ordin><자치법규ID>1</자치법규ID><자치법규명>{long_name}</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명></Ordin>").as_bytes(),
            "1",
        )
        .unwrap();
        let second = parse_ordinance(
            format!("<Ordin><자치법규ID>2</자치법규ID><자치법규명>{long_name}</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명></Ordin>").as_bytes(),
            "2",
        )
        .unwrap();
        let mut registry = PathRegistry::new();
        let first_path = ordinance_path(&first, &mut registry);
        let second_path = ordinance_path(&second, &mut registry);
        assert_ne!(first_path, second_path);
        assert!(first_path.to_string_lossy().contains("_1/본문.md"));
        assert!(second_path.to_string_lossy().contains("_2/본문.md"));
    }

    #[test]
    fn parses_observed_article_tags_and_extra_type_codes() {
        let xml = "<Ordin><자치법규ID>2240395</자치법규ID><자치법규명>서울특별시 기준</자치법규명><자치법규종류>C0010</자치법규종류><지자체기관명>제주도교육청</지자체기관명><조><조문번호>000100</조문번호><조제목>목적</조제목><조내용>제1조(목적) 내용</조내용></조></Ordin>";
        let ordinance = parse_ordinance(xml.as_bytes(), "2240395").unwrap();
        assert_eq!(ordinance.ordinance_type, "고시");
        assert_eq!(
            split_jurisdiction(&ordinance.jurisdiction).unwrap(),
            ("제주특별자치도".to_string(), "_교육청".to_string())
        );
        assert!(render_markdown(&ordinance).contains("##### 제1조 (목적)"));
    }

    #[test]
    fn preserves_structure_branch_and_article_titles() {
        let xml = r#"<Ordin>
            <자치법규ID>2198287</자치법규ID>
            <자치법규명>남동구 재난 및 안전관리 기본 조례</자치법규명>
            <자치법규종류>C0001</자치법규종류>
            <지자체기관명>인천광역시 남동구</지자체기관명>
            <조문>
                <조><조문번호>000000</조문번호><조문여부>N</조문여부><조제목></조제목><조내용>제1장 총칙</조내용></조>
                <조><조문번호>000100</조문번호><조문여부>Y</조문여부><조제목>목적</조제목><조내용>제1조(목적) 이 조례는 테스트를 목적으로 한다.</조내용></조>
                <조><조문번호>000702</조문번호><조문여부>Y</조문여부><조제목>재난안전예산조정위원회</조제목><조내용>제7조의2(재난안전예산조정위원회) 위원회를 둔다.</조내용></조>
                <조><조문번호>001000</조문번호><조문여부>Y</조문여부><조제목>관계기관 등의 협조</조제목><조내용>제10조(관계기관 등의 협조) 관계 기관·단체에 협조를 요청할 수 있다.</조내용></조>
            </조문>
        </Ordin>"#;
        let ordinance = parse_ordinance(xml.as_bytes(), "2198287").unwrap();

        assert_eq!(ordinance.articles.len(), 4);
        assert_eq!(ordinance.articles[0].no, "0");
        assert_eq!(ordinance.articles[0].kind, "전문");
        assert_eq!(ordinance.articles[1].title, "목적");
        assert_eq!(ordinance.articles[2].no, "7");
        assert_eq!(ordinance.articles[2].branch_no, "2");
        assert_eq!(ordinance.articles[2].title, "재난안전예산조정위원회");
        assert_eq!(ordinance.articles[3].title, "관계기관 등의 협조");

        let markdown = render_markdown(&ordinance);
        assert!(markdown.contains("## 제1장 총칙"));
        assert!(!markdown.contains("##### 제0조"));
        assert!(!markdown.contains("##### 제702조"));
        assert!(markdown.contains("##### 제1조 (목적)\n\n이 조례는 테스트를 목적으로 한다."));
        assert!(markdown.contains("##### 제7조의2 (재난안전예산조정위원회)\n\n위원회를 둔다."));
        assert!(markdown.contains("##### 제10조 (관계기관 등의 협조)"));
        assert!(markdown.contains("관계 기관ㆍ단체에 협조를 요청할 수 있다."));
    }

    #[test]
    fn normalizes_historical_jurisdiction_names() {
        assert_eq!(
            split_jurisdiction("강원도 춘천시").unwrap(),
            ("강원특별자치도".to_string(), "춘천시".to_string())
        );
        assert_eq!(
            split_jurisdiction("전라북도 전주시").unwrap(),
            ("전북특별자치도".to_string(), "전주시".to_string())
        );
        assert_eq!(
            split_jurisdiction("제주도 제주시").unwrap(),
            ("제주특별자치도".to_string(), "제주시".to_string())
        );
        assert_eq!(
            split_jurisdiction("전남광주통합특별시 남구").unwrap(),
            ("전남광주통합특별시".to_string(), "남구".to_string())
        );
        assert_eq!(
            split_jurisdiction("전남광주통합특별시교육청").unwrap(),
            ("전남광주통합특별시".to_string(), "_교육청".to_string())
        );
    }

    /// 개편 전 발령기관 표기는 옛 명칭으로 해석해야 한다.
    /// 떼지 않으면 `_미상/` 으로 떨어져 한 기관의 자치법규가 두 갈래로 갈린다.
    #[test]
    fn resolves_former_jurisdiction_marker() {
        assert_eq!(
            split_jurisdiction("(구)전라남도").unwrap(),
            ("전라남도".to_string(), "_본청".to_string())
        );
        assert_eq!(
            split_jurisdiction("(구)광주광역시교육청").unwrap(),
            ("광주광역시".to_string(), "_교육청".to_string())
        );
        assert_eq!(
            split_jurisdiction(" ( 구 ) 전라남도 여수시").unwrap(),
            ("전라남도".to_string(), "여수시".to_string())
        );
        // 이름 중간의 '(구)' 는 건드리지 않는다
        assert_eq!(
            split_jurisdiction("광주광역시 동구(구)").unwrap(),
            ("광주광역시".to_string(), "동구(구)".to_string())
        );
    }

    /// HANJA_ALIAS 전 항목이 Python 구현과 동일해야 한다.
    /// 하나라도 빠지면 같은 자치법규가 여기서는 `_미상/` 으로, Python 에서는
    /// 정상 경로로 가서 두 산출물이 갈린다.
    #[test]
    fn applies_every_python_hanja_alias() {
        assert_eq!(
            split_jurisdiction("서울特別市").unwrap(),
            ("서울특별시".to_string(), "_본청".to_string())
        );
        assert_eq!(
            split_jurisdiction("서울特別市 강남구").unwrap(),
            ("서울특별시".to_string(), "강남구".to_string())
        );
        assert_eq!(
            split_jurisdiction("제주도교육청").unwrap(),
            ("제주특별자치도".to_string(), "_교육청".to_string())
        );
    }

    #[test]
    fn renders_addenda_when_articles_are_empty() {
        let xml = "<Ordin><자치법규ID>1</자치법규ID><자치법규명>부칙 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><부칙><부칙내용>이 조례는 공포한 날부터 시행한다.</부칙내용></부칙></Ordin>";
        let ordinance = parse_ordinance(xml.as_bytes(), "1").unwrap();
        let markdown = render_markdown(&ordinance);
        assert!(markdown.contains("본문출처: 'api-text'"));
        assert!(markdown.contains("## 부칙\n\n이 조례는 공포한 날부터 시행한다."));
    }

    #[test]
    fn render_markdown_escapes_accidental_markdown_links() {
        let xml = "<Ordin><자치법규ID>1</자치법규ID><자치법규명>부칙 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><부칙><부칙내용>[별표4](생략)을 적용한다.</부칙내용></부칙></Ordin>";
        let ordinance = parse_ordinance(xml.as_bytes(), "1").unwrap();
        let markdown = render_markdown(&ordinance);
        assert!(markdown.contains("\\[별표4](생략)"));
    }

    #[test]
    fn renders_attachment_links() {
        let xml = "<Ordin><자치법규ID>1</자치법규ID><자치법규명>첨부 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><조문내용>제1조 목적</조문내용><별표><별표단위><별표번호>0001</별표번호><별표가지번호>00</별표가지번호><별표구분>서식</별표구분><별표제목><![CDATA[[별지 제1호서식] 신청서]]></별표제목><별표첨부파일구분>hwp</별표첨부파일구분><별표첨부파일명><![CDATA[http://www.law.go.kr/flDownload.do?gubun=ELIS&flSeq=1&flNm=test]]></별표첨부파일명></별표단위></별표></Ordin>";
        let ordinance = parse_ordinance(xml.as_bytes(), "1").unwrap();
        let markdown = render_markdown(&ordinance);
        assert!(markdown.contains("첨부파일:\n  - 별표번호: '0001'"));
        assert!(markdown.contains("별표구분: '서식'"));
        assert!(markdown.contains("제목: '[별지 제1호서식] 신청서'"));
        assert!(markdown.contains(
            "파일링크: 'http://www.law.go.kr/flDownload.do?gubun=ELIS&flSeq=1&flNm=test'"
        ));
    }

    #[test]
    fn renders_neutral_stub_when_body_is_missing() {
        let xml = "<Ordin><자치법규ID>1</자치법규ID><자치법규명>첨부 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><별표><별표단위><별표첨부파일구분>pdf</별표첨부파일구분><별표첨부파일명>https://example.test/file.pdf</별표첨부파일명></별표단위></별표></Ordin>";
        let ordinance = parse_ordinance(xml.as_bytes(), "1").unwrap();
        let markdown = render_markdown(&ordinance);
        assert!(markdown.contains("본문은 첨부파일 또는 원문을 참조하세요."));
        assert!(!markdown.contains("첨부파일(HWP)"));
    }

    #[test]
    fn invalid_compact_dates_fall_back_to_epoch_for_commit_timestamp() {
        assert_eq!(compact_date_or_epoch("20240229"), "20240229");
        assert_eq!(compact_date_or_epoch("20240231"), "19700101");
        assert_eq!(compact_date_or_epoch("20241301"), "19700101");
        assert_eq!(format_date("20240231"), "20240231");
        assert_eq!(
            promulgation_date("20240231"),
            ("1970-01-01".to_string(), true)
        );
        assert_eq!(compact_date_or_epoch("19691231"), "19700101");
        assert_eq!(compact_sort_date("19691231"), "19691231");
        assert_eq!(
            commit_timestamp("20240231").unwrap(),
            commit_timestamp("19700101").unwrap()
        );
    }

    #[test]
    fn parses_cdata_fields() {
        let xml = "<Ordin><자치법규ID>1</자치법규ID><자치법규명><![CDATA[CDATA 조례]]></자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><조문내용><![CDATA[제1조 목적]]></조문내용></Ordin>";
        let ordinance = parse_ordinance(xml.as_bytes(), "1").unwrap();
        assert_eq!(ordinance.name, "CDATA 조례");
        assert_eq!(ordinance.body, "제1조 목적");
    }

    #[test]
    fn normalizes_and_quotes_yaml_sensitive_name() {
        let xml = "<Ordin><자치법규ID>1</자치법규ID><자치법규명>서울특별시 옥외행사 안전관리에\n등에 관한 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><조문내용>제1조 목적</조문내용></Ordin>";
        let ordinance = parse_ordinance(xml.as_bytes(), "1").unwrap();
        assert_eq!(
            ordinance.name,
            "서울특별시 옥외행사 안전관리에 등에 관한 조례"
        );
        assert!(
            render_markdown(&ordinance)
                .contains("자치법규명: '서울특별시 옥외행사 안전관리에 등에 관한 조례'")
        );
    }

    #[test]
    fn bare_repo_uses_main_and_one_commit_per_ordinance() {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("cache");
        fs::create_dir(&cache).unwrap();
        fs::write(
            cache.join("2000111.xml"),
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규일련번호>1</자치법규일련번호><자치법규명>서울특별시 테스트 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240504</공포일자><공포번호>1</공포번호><조문내용>제1조 목적</조문내용></Ordin>",
        )
        .unwrap();
        let repo = temp.path().join("out.git");
        compile_bare_repo(&cache, &repo, None).unwrap();
        git_ok(&repo, ["fsck", "--full"]);
        assert_eq!(git_stdout(&repo, ["rev-list", "--count", "--all"]), "2");
        assert_eq!(
            git_stdout(&repo, ["symbolic-ref", "--short", "HEAD"]),
            "main"
        );
        assert!(git_stdout(&repo, ["ls-tree", "-r", "--name-only", "HEAD"]).contains("본문.md"));

        let checkout = temp.path().join("checkout");
        let status = Command::new("git")
            .args(["clone", "--quiet"])
            .arg(&repo)
            .arg(&checkout)
            .status()
            .unwrap();
        assert!(status.success());
        assert!(
            checkout
                .join("서울특별시/_본청/조례/서울특별시 테스트 조례/본문.md")
                .exists()
        );
    }

    #[test]
    fn bare_repo_deduplicates_legacy_id_and_history_serial() {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("cache");
        let history = cache.join("history");
        fs::create_dir_all(&history).unwrap();
        let legacy = "<Ordin><자치법규ID>2000111</자치법규ID><자치법규일련번호>1</자치법규일련번호><자치법규명>서울특별시 테스트 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240504</공포일자><공포번호>1</공포번호><조문내용>legacy</조문내용></Ordin>";
        let historical = legacy.replace("legacy", "historical");
        fs::write(cache.join("2000111.xml"), legacy).unwrap();
        fs::write(history.join("1.xml"), historical).unwrap();
        let repo = temp.path().join("out.git");

        compile_bare_repo(&cache, &repo, None).unwrap();

        assert_eq!(git_stdout(&repo, ["rev-list", "--count", "--all"]), "2");
        let checkout = temp.path().join("checkout");
        assert!(
            Command::new("git")
                .args(["clone", "--quiet"])
                .arg(&repo)
                .arg(&checkout)
                .status()
                .unwrap()
                .success()
        );
        let markdown = fs::read_to_string(
            checkout.join("서울특별시/_본청/조례/서울특별시 테스트 조례/본문.md"),
        )
        .unwrap();
        assert!(markdown.contains("historical"));
        assert!(!markdown.contains("legacy"));
    }

    #[test]
    fn bare_repo_removes_stale_path_when_ordinance_path_changes() {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("cache");
        fs::create_dir(&cache).unwrap();
        fs::write(
            cache.join("100.xml"),
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규일련번호>1</자치법규일련번호><자치법규명>이전 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240101</공포일자><공포번호>1</공포번호><조문내용>이전 본문</조문내용></Ordin>",
        )
        .unwrap();
        fs::write(
            cache.join("200.xml"),
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규일련번호>2</자치법규일련번호><자치법규명>새 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240201</공포일자><공포번호>2</공포번호><조문내용>새 본문</조문내용></Ordin>",
        )
        .unwrap();
        let repo = temp.path().join("out.git");

        compile_bare_repo(&cache, &repo, None).unwrap();

        git_ok(&repo, ["fsck", "--full"]);
        assert_eq!(git_stdout(&repo, ["rev-list", "--count", "--all"]), "3");
        let files = git_stdout(&repo, ["ls-tree", "-r", "--name-only", "HEAD"]);
        assert!(files.contains("서울특별시/_본청/조례/새 조례/본문.md"));
        assert!(!files.contains("서울특별시/_본청/조례/이전 조례/본문.md"));
    }

    #[test]
    fn bare_repo_commits_repealed_ordinance_as_deletion() {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("cache");
        fs::create_dir(&cache).unwrap();
        fs::write(
            cache.join("100.xml"),
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규일련번호>1</자치법규일련번호><자치법규명>서울특별시 폐지대상 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240101</공포일자><공포번호>1</공포번호><제개정정보>제정</제개정정보><조문내용>이전 본문</조문내용></Ordin>",
        )
        .unwrap();
        fs::write(
            cache.join("200.xml"),
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규일련번호>2</자치법규일련번호><자치법규명>서울특별시 폐지대상 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240201</공포일자><공포번호>2</공포번호><제개정정보>폐지</제개정정보><조문내용>폐지 본문</조문내용></Ordin>",
        )
        .unwrap();
        let repo = temp.path().join("out.git");

        compile_bare_repo(&cache, &repo, None).unwrap();

        git_ok(&repo, ["fsck", "--full"]);
        assert_eq!(git_stdout(&repo, ["rev-list", "--count", "--all"]), "3");
        let files = git_stdout(&repo, ["ls-tree", "-r", "--name-only", "HEAD"]);
        assert!(!files.contains("서울특별시/_본청/조례/서울특별시 폐지대상 조례/본문.md"));
    }

    #[test]
    fn bare_repo_commits_repeal_without_cached_predecessor() {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("cache");
        fs::create_dir(&cache).unwrap();
        fs::write(
            cache.join("2.xml"),
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규일련번호>2</자치법규일련번호><자치법규명>서울특별시 폐지대상 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240201</공포일자><공포번호>2</공포번호><제개정정보>폐지</제개정정보><조문내용>폐지 본문</조문내용></Ordin>",
        )
        .unwrap();
        let repo = temp.path().join("out.git");

        compile_bare_repo(&cache, &repo, None).unwrap();

        git_ok(&repo, ["fsck", "--full"]);
        assert_eq!(git_stdout(&repo, ["rev-list", "--count", "--all"]), "2");
        assert_eq!(
            git_stdout(&repo, ["ls-tree", "-r", "--name-only", "HEAD"]),
            "README.md"
        );
        assert!(git_stdout(&repo, ["log", "-1", "--format=%B"]).contains("자치법규일련번호: 2"));
    }

    #[test]
    fn bare_repo_orders_pre_epoch_revisions_by_real_date_before_clamping_timestamp() {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("cache");
        fs::create_dir(&cache).unwrap();
        fs::write(
            cache.join("700910.xml"),
            "<Ordin><자치법규ID>2139677</자치법규ID><자치법규일련번호>700910</자치법규일련번호><자치법규명>仁川市立第三市民館設置條例</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>인천광역시</지자체기관명><공포일자>19690217</공포일자><제개정정보>폐지</제개정정보></Ordin>",
        )
        .unwrap();
        fs::write(
            cache.join("702913.xml"),
            "<Ordin><자치법규ID>2139677</자치법규ID><자치법규일련번호>702913</자치법규일련번호><자치법규명>仁川市立第三市民館設置條例</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>인천광역시</지자체기관명><공포일자>19590105</공포일자><제개정정보>제정</제개정정보></Ordin>",
        )
        .unwrap();
        let repo = temp.path().join("out.git");

        compile_bare_repo(&cache, &repo, None).unwrap();

        assert_eq!(git_stdout(&repo, ["rev-list", "--count", "--all"]), "3");
        assert_eq!(
            git_stdout(&repo, ["ls-tree", "-r", "--name-only", "HEAD"]),
            "README.md"
        );
    }

    #[test]
    fn compile_dir_removes_stale_path_when_ordinance_path_changes() {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("cache");
        fs::create_dir(&cache).unwrap();
        fs::write(
            cache.join("100.xml"),
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규일련번호>1</자치법규일련번호><자치법규명>이전 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240101</공포일자><공포번호>1</공포번호><조문내용>이전 본문</조문내용></Ordin>",
        )
        .unwrap();
        fs::write(
            cache.join("200.xml"),
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규일련번호>2</자치법규일련번호><자치법규명>새 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240201</공포일자><공포번호>2</공포번호><조문내용>새 본문</조문내용></Ordin>",
        )
        .unwrap();
        let output = temp.path().join("out");

        compile_dir(&cache, &output, None).unwrap();

        assert!(
            output
                .join("서울특별시/_본청/조례/새 조례/본문.md")
                .exists()
        );
        assert!(
            !output
                .join("서울특별시/_본청/조례/이전 조례/본문.md")
                .exists()
        );
    }

    #[test]
    fn compile_dir_removes_repealed_ordinance_from_head() {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("cache");
        fs::create_dir(&cache).unwrap();
        fs::write(
            cache.join("100.xml"),
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규일련번호>1</자치법규일련번호><자치법규명>서울특별시 폐지대상 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240101</공포일자><공포번호>1</공포번호><제개정정보>제정</제개정정보><조문내용>이전 본문</조문내용></Ordin>",
        )
        .unwrap();
        fs::write(
            cache.join("200.xml"),
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규일련번호>2</자치법규일련번호><자치법규명>서울특별시 폐지대상 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240201</공포일자><공포번호>2</공포번호><제개정정보>폐지</제개정정보><조문내용>폐지 본문</조문내용></Ordin>",
        )
        .unwrap();
        let output = temp.path().join("out");

        compile_dir(&cache, &output, None).unwrap();

        assert!(
            !output
                .join("서울특별시/_본청/조례/서울특별시 폐지대상 조례/본문.md")
                .exists()
        );
    }

    #[test]
    fn compile_dir_applies_revisions_in_promulgation_order() {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("cache");
        fs::create_dir(&cache).unwrap();
        fs::write(
            cache.join("100.xml"),
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규일련번호>2</자치법규일련번호><자치법규명>서울특별시 테스트 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240504</공포일자><공포번호>2</공포번호><조문내용>최신 본문</조문내용></Ordin>",
        )
        .unwrap();
        fs::write(
            cache.join("200.xml"),
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규일련번호>1</자치법규일련번호><자치법규명>서울특별시 테스트 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240101</공포일자><공포번호>1</공포번호><조문내용>이전 본문</조문내용></Ordin>",
        )
        .unwrap();
        let output = temp.path().join("out");

        compile_dir(&cache, &output, None).unwrap();

        let markdown =
            fs::read_to_string(output.join("서울특별시/_본청/조례/서울특별시 테스트 조례/본문.md"))
                .unwrap();
        assert!(markdown.contains("공포일자: 2024-05-04"));
        assert!(markdown.contains("공포번호: '2'"));
        assert!(markdown.contains("최신 본문"));
        assert!(!markdown.contains("이전 본문"));
    }

    #[test]
    fn compile_dir_applies_same_day_revisions_by_serial() {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("cache");
        fs::create_dir(&cache).unwrap();
        fs::write(
            cache.join("200.xml"),
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규일련번호>2</자치법규일련번호><자치법규명>서울특별시 테스트 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240504</공포일자><공포번호>2</공포번호><조문내용>같은 날 최신 본문</조문내용></Ordin>",
        )
        .unwrap();
        fs::write(
            cache.join("100.xml"),
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규일련번호>1</자치법규일련번호><자치법규명>서울특별시 테스트 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240504</공포일자><공포번호>1</공포번호><조문내용>같은 날 이전 본문</조문내용></Ordin>",
        )
        .unwrap();
        let output = temp.path().join("out");

        compile_dir(&cache, &output, None).unwrap();

        let markdown =
            fs::read_to_string(output.join("서울특별시/_본청/조례/서울특별시 테스트 조례/본문.md"))
                .unwrap();
        assert!(markdown.contains("자치법규일련번호: '2'"));
        assert!(markdown.contains("공포번호: '2'"));
        assert!(markdown.contains("같은 날 최신 본문"));
        assert!(!markdown.contains("같은 날 이전 본문"));
    }

    #[test]
    fn bare_repo_rejects_empty_valid_entries() {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("cache");
        fs::create_dir(&cache).unwrap();
        fs::write(
            cache.join("2000111.xml"),
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규명>기타</자치법규명><자치법규종류>C0006</자치법규종류></Ordin>",
        )
        .unwrap();
        let repo = temp.path().join("out.git");
        let error = compile_bare_repo(&cache, &repo, None).unwrap_err();
        assert!(error.to_string().contains("no valid ordinance XML"));
        assert!(!repo.exists());
    }

    #[test]
    fn bare_repo_rejects_unparsable_xml_before_writing_valid_entries() {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("cache");
        fs::create_dir(&cache).unwrap();
        fs::write(cache.join("bad.xml"), "<Ordin><").unwrap();
        fs::write(
            cache.join("2000111.xml"),
            "<Ordin><자치법규ID>2000111</자치법규ID><자치법규일련번호>1</자치법규일련번호><자치법규명>서울특별시 테스트 조례</자치법규명><자치법규종류>C0001</자치법규종류><지자체기관명>서울특별시</지자체기관명><공포일자>20240504</공포일자><공포번호>1</공포번호><조문내용>제1조 목적</조문내용></Ordin>",
        )
        .unwrap();
        let repo = temp.path().join("out.git");

        let error = compile_bare_repo(&cache, &repo, None).unwrap_err();
        assert!(error.to_string().contains("failed to parse ordinance XML"));
        assert!(!repo.exists());
    }

    #[test]
    fn bare_repo_preserves_existing_output_when_no_valid_entries_exist() {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("cache");
        fs::create_dir(&cache).unwrap();
        fs::write(cache.join("bad.xml"), "<Ordin><").unwrap();
        let repo = temp.path().join("out.git");
        fs::create_dir(&repo).unwrap();
        fs::write(repo.join("marker"), "keep").unwrap();

        let error = compile_bare_repo(&cache, &repo, None).unwrap_err();
        assert!(error.to_string().contains("failed to parse ordinance XML"));
        assert_eq!(fs::read_to_string(repo.join("marker")).unwrap(), "keep");
    }

    fn git_ok<const N: usize>(repo: &Path, args: [&str; N]) {
        let output = Command::new("git")
            .arg("-c")
            .arg("core.quotePath=false")
            .arg("-C")
            .arg(repo)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn git_stdout<const N: usize>(repo: &Path, args: [&str; N]) -> String {
        let output = Command::new("git")
            .arg("-c")
            .arg("core.quotePath=false")
            .arg("-C")
            .arg(repo)
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }
}
