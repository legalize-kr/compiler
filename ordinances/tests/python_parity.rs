use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

const SAMPLE_XML: &str = r#"<자치법규>
  <자치법규ID>2000111</자치법규ID>
  <자치법규일련번호>12345</자치법규일련번호>
  <자치법규명>Ordinance of Dalseo-gu of Daegu Metropolitan City for Attraction of and Support for Business</자치법규명>
  <자치법규종류>C0001</자치법규종류>
  <지자체기관명>(구)전라남도교육청</지자체기관명>
  <공포일자>20210930</공포일자>
  <공포번호>7825</공포번호>
  <시행일자>202330  </시행일자>
  <제개정구분명>일부개정</제개정구분명>
  <자치법규분야명>일반공공행정</자치법규분야명>
  <담당부서명>4&#8228;3지원과</담당부서명>
  <조문>
    <조>
      <조문번호>000000</조문번호>
      <조문여부>N</조문여부>
      <조제목></조제목>
      <조내용>제1장 총칙</조내용>
    </조>
    <조>
      <조문번호>000001</조문번호>
      <조문여부>N</조문여부>
      <조제목></조제목>
      <조내용>제１장 전각 숫자 구조</조내용>
    </조>
    <조>
      <조문번호>000100</조문번호>
      <조문여부>Y</조문여부>
      <조제목>목적</조제목>
      <조내용>제1조(목적) 이 조례는 테스트를 목적으로 한다.</조내용>
    </조>
    <조>
      <조문번호>000702</조문번호>
      <조문여부>Y</조문여부>
      <조제목>재난안전예산조정위원회</조제목>
      <조내용>제7조의2(재난안전예산조정위원회) 위원회를 둔다.</조내용>
    </조>
    <조>
      <조문번호>000802</조문번호>
      <조문여부>Y</조문여부>
      <조제목></조제목>
      <조내용>제8조2 삭제한다.</조내용>
    </조>
    <조>
      <조문번호>000902</조문번호>
      <조문여부>Y</조문여부>
      <조제목>직무위임</조제목>
      <조내용>제9조의 2(직무위임) 삭제한다.</조내용>
    </조>
    <조>
      <조문번호>001000</조문번호>
      <조문여부>Y</조문여부>
      <조제목>관계기관 등의 협조</조제목>
      <조내용>제10조(관계기관 등의 협조) 관계 기관·단체의 이권(利權)에 관하여 협조를 요청할 수 있다.</조내용>
    </조>
    <조>
      <조문번호>010000</조문번호>
      <조문여부>Y</조문여부>
      <조제목>자료관리</조제목>
      <조내용>제100조(자료관리) 자료를 관리한다.</조내용>
    </조>
  </조문>
  <부칙>
    <부칙공포일자>20210930</부칙공포일자>
    <부칙공포번호>7825</부칙공포번호>
    <부칙내용>이 조례는 공포한 날부터 시행한다.</부칙내용>
    <부칙공포일자>20220101</부칙공포일자>
    <부칙공포번호>8000</부칙공포번호>
    <부칙내용>이 조례는 2022년 1월 1일부터 시행한다.</부칙내용>
  </부칙>
  <별표>
    <별표단위 별표키="1">
      <별표번호>0001</별표번호>
      <별표가지번호>00</별표가지번호>
      <별표구분>서식</별표구분>
      <별표제목><![CDATA[[별표 8] 연구직 및 지도직공무원 경력경쟁임용과 전직을 위한 자격증 구분 및 전직시험이 면제되는 자격증 구분표(서울특별시 테스트 조례)]]></별표제목>
      <별표첨부파일구분>hwp</별표첨부파일구분>
      <별표첨부파일명><![CDATA[http://www.law.go.kr/flDownload.do?gubun=ELIS&flSeq=1&flNm=test]]></별표첨부파일명>
    </별표단위>
  </별표>
</자치법규>"#;

#[test]
fn fixture_matches_python_pipeline_converter() {
    let Some(pipeline) = pipeline_dir() else {
        eprintln!("skipping Python parity test: legalize-pipeline checkout not found");
        return;
    };
    assert!(
        pipeline.join("ordinances").is_dir(),
        "legalize-pipeline checkout does not contain ordinances/: {}",
        pipeline.display()
    );

    let temp = tempfile::tempdir().unwrap();
    let cache_dir = temp.path().join("cache");
    let output_dir = temp.path().join("out");
    fs::create_dir(&cache_dir).unwrap();
    fs::write(cache_dir.join("2000111.xml"), SAMPLE_XML).unwrap();

    let status = Command::new(env!("CARGO_BIN_EXE_ordinance-kr-compiler"))
        .arg(&cache_dir)
        .arg("-o")
        .arg(&output_dir)
        .arg("--tree")
        .status()
        .unwrap();
    assert!(status.success());

    let (expected_path, expected_markdown) = python_reference(SAMPLE_XML);
    // 픽스처의 발령기관은 '(구)전라남도교육청' 이다. 개편 전 표기이므로 옛 명칭으로
    // 해석되어야 하며, '_미상/' 으로 떨어지면 한 기관의 자치법규가 두 갈래로 갈린다.
    assert!(
        expected_path.starts_with("전라남도/_교육청/"),
        "expected former-marker jurisdiction to resolve, got {expected_path}"
    );
    let actual_path = output_dir.join(Path::new(&expected_path));
    let actual_markdown = fs::read_to_string(&actual_path)
        .unwrap_or_else(|err| panic!("read {}: {err}", actual_path.display()));

    assert_eq!(actual_markdown, expected_markdown);
    assert!(actual_markdown.contains("자치법규명: 'Ordinance of Dalseo-gu of Daegu Metropolitan City for Attraction of and Support\n  for Business'"));
    assert!(actual_markdown.contains("시행일자: '202330  '"));
    assert!(actual_markdown.contains("담당부서: '4․3지원과'"));
    assert!(!actual_markdown.contains("##### 제0조"));
    assert!(!actual_markdown.contains("##### 제702조"));
    assert!(actual_markdown.contains("## 제１장 전각 숫자 구조"));
    assert!(actual_markdown.contains("##### 제1조 (목적)"));
    assert!(actual_markdown.contains("##### 제7조의2 (재난안전예산조정위원회)"));
    assert!(actual_markdown.contains("##### 제8조의2\n\n2 삭제한다."));
    assert!(actual_markdown.contains("##### 제9조의2 (직무위임)\n\n의 2(직무위임) 삭제한다."));
    assert!(
        actual_markdown.contains("관계 기관ㆍ단체의 이권(利權)에 관하여 협조를 요청할 수 있다.")
    );
    assert!(actual_markdown.contains("##### 제100조 (자료관리)\n\n자료를 관리한다."));
    assert!(actual_markdown.contains("구분표(서울특별시 테스트\n      조례)'"));
    assert_eq!(actual_markdown.matches("## 부칙").count(), 1);
    assert!(actual_markdown.contains("이 조례는 공포한 날부터 시행한다."));
    assert!(actual_markdown.contains("이 조례는 2022년 1월 1일부터 시행한다."));
}

#[test]
fn title_whitespace_and_incomplete_dates_match_python() {
    let xml = SAMPLE_XML
        .replace("<조제목>목적</조제목>", "<조제목> \n목적 </조제목>")
        .replace("20210930", "2000011 ");
    let (path, expected) = python_reference(&xml);
    assert!(expected.contains("공포일자: '2000011 '"));
    assert!(expected.contains("##### 제1조 ( \n목적 )"));
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    fs::create_dir(&cache).unwrap();
    fs::write(cache.join("12345.xml"), xml).unwrap();
    let output = temp.path().join("tree");
    let result = Command::new(env!("CARGO_BIN_EXE_ordinance-kr-compiler"))
        .arg(&cache)
        .arg("-o")
        .arg(&output)
        .arg("--tree")
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(fs::read_to_string(output.join(&path)).unwrap(), expected);
    let pipeline = pipeline_dir().expect("legalize-pipeline checkout is required");
    let python_repo = temp.path().join("python");
    let python = Command::new(std::env::var("PYTHON").unwrap_or_else(|_| "python".into()))
        .args(["-c", "import sys, subprocess; from pathlib import Path; from ordinances.import_ordinances import import_from_cache; repo=Path(sys.argv[1]); subprocess.run(['git', 'init', '-q', '-b', 'main', str(repo)], check=True); stats=import_from_cache(repo, commit=True); assert stats['committed']==1 and stats['errors']==0, stats"])
        .arg(&python_repo).env("PYTHONPATH", &pipeline)
        .env("LEGALIZE_ORDINANCE_CACHE_DIR", &cache).output().unwrap();
    assert!(
        python.status.success(),
        "{}",
        String::from_utf8_lossy(&python.stderr)
    );
    assert_eq!(
        fs::read_to_string(python_repo.join(&path)).unwrap(),
        expected
    );
    let bare = temp.path().join("rust.git");
    let rust = Command::new(env!("CARGO_BIN_EXE_ordinance-kr-compiler"))
        .arg(&cache)
        .arg("-o")
        .arg(&bare)
        .output()
        .unwrap();
    assert!(
        rust.status.success(),
        "{}",
        String::from_utf8_lossy(&rust.stderr)
    );
    for repo in [&python_repo, &bare] {
        let date = Command::new("git")
            .arg("-C")
            .arg(repo)
            .args(["log", "-1", "--format=%aI"])
            .output()
            .unwrap();
        assert!(date.status.success());
        assert_eq!(
            String::from_utf8(date.stdout).unwrap().trim(),
            "1970-01-01T12:00:00+09:00"
        );
    }
}

#[test]
fn new_integrated_jurisdiction_matches_python_pipeline_converter() {
    let Some(pipeline) = pipeline_dir() else {
        eprintln!("skipping Python parity test: legalize-pipeline checkout not found");
        return;
    };
    assert!(pipeline.join("ordinances").is_dir());

    let xml = SAMPLE_XML
        .replace("(구)전라남도교육청", "전남광주통합특별시 남구")
        .replace(
            "<자치법규ID>2000111</자치법규ID>",
            "<자치법규ID>2264080</자치법규ID>",
        )
        .replace(
            "<자치법규일련번호>12345</자치법규일련번호>",
            "<자치법규일련번호>2142049</자치법규일련번호>",
        );
    let temp = tempfile::tempdir().unwrap();
    let cache_dir = temp.path().join("cache");
    let output_dir = temp.path().join("out");
    fs::create_dir(&cache_dir).unwrap();
    fs::write(cache_dir.join("2142049.xml"), &xml).unwrap();

    let status = Command::new(env!("CARGO_BIN_EXE_ordinance-kr-compiler"))
        .arg(&cache_dir)
        .arg("-o")
        .arg(&output_dir)
        .arg("--tree")
        .status()
        .unwrap();
    assert!(status.success());

    let (expected_path, expected_markdown) = python_reference(&xml);
    assert!(expected_path.starts_with("전남광주통합특별시/남구/"));
    let actual_path = output_dir.join(&expected_path);
    assert_eq!(fs::read_to_string(actual_path).unwrap(), expected_markdown);
}

#[test]
fn current_source_annotations_match_python_in_all_modes() {
    let pipeline = pipeline_dir().expect("legalize-pipeline checkout is required");
    let xml = fs::read_to_string(pipeline.join("tests/fixtures/ordinances/upstream-2178831.xml"))
        .unwrap();
    let (expected_path, expected_markdown) = python_reference(&xml);
    assert_eq!(expected_markdown.matches("<개정 2026.10.14.>").count(), 10);
    assert!(expected_markdown.contains("3.<삭제 2026.10.14.>"));
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    fs::create_dir_all(cache.join("history")).unwrap();
    fs::write(cache.join("history/2178831.xml"), xml).unwrap();
    for mode in [None, Some("--tree"), Some("--validate")] {
        let output = temp
            .path()
            .join(mode.unwrap_or("bare").trim_start_matches("--"));
        let mut command = Command::new(env!("CARGO_BIN_EXE_ordinance-kr-compiler"));
        command.arg(&cache).arg("-o").arg(&output);
        if let Some(mode) = mode {
            command.arg(mode);
        }
        let result = command.output().unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        if mode == Some("--validate") {
            assert!(!output.exists());
            continue;
        }
        let actual = if mode == Some("--tree") {
            fs::read_to_string(output.join(&expected_path)).unwrap()
        } else {
            let blob = Command::new("git")
                .arg("--git-dir")
                .arg(&output)
                .arg("show")
                .arg(format!("HEAD:{expected_path}"))
                .output()
                .unwrap();
            assert!(blob.status.success());
            String::from_utf8(blob.stdout).unwrap()
        };
        assert_eq!(actual, expected_markdown, "mode={mode:?}");
    }
}

fn python_reference(xml: &str) -> (String, String) {
    let pipeline = pipeline_dir().expect("legalize-pipeline checkout is required");
    let script = r#"
import sys
from ordinances import converter
xml = sys.stdin.read()
path, markdown = converter.xml_to_markdown(xml)
print(path)
print("===MARKDOWN===")
print(markdown, end="")
"#;
    let output = Command::new(std::env::var("PYTHON").unwrap_or_else(|_| "python".to_string()))
        .arg("-c")
        .arg(script)
        .env("PYTHONPATH", &pipeline)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .and_then(|mut child| {
            use std::io::Write;
            child.stdin.as_mut().unwrap().write_all(xml.as_bytes())?;
            child.wait_with_output()
        })
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    let (path, markdown) = stdout.split_once("\n===MARKDOWN===\n").unwrap();
    (path.to_string(), markdown.to_string())
}

fn pipeline_dir() -> Option<PathBuf> {
    if let Ok(path) = std::env::var("LEGALIZE_PIPELINE_ROOT") {
        return Some(PathBuf::from(path));
    }
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_path_buf();
    let mut candidates = vec![repo_root.join("legalize-pipeline")];
    if let Some(parent) = repo_root.parent() {
        candidates.push(parent.join("legalize-pipeline"));
    }
    candidates
        .into_iter()
        .find(|path| path.join("ordinances").is_dir())
}

#[test]
fn malformed_cache_fails_all_compiler_modes() {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    fs::create_dir(&cache).unwrap();
    fs::write(cache.join("12345.xml"), SAMPLE_XML).unwrap();
    fs::write(cache.join("bad.xml"), "<Ordin><").unwrap();
    for mode in [None, Some("--tree"), Some("--validate")] {
        let output = temp.path().join("rust-output");
        let mut command = Command::new(env!("CARGO_BIN_EXE_ordinance-kr-compiler"));
        command.arg(&cache).arg("-o").arg(&output);
        if let Some(mode) = mode {
            command.arg(mode);
        }
        let result = command.output().unwrap();
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr).contains("failed to parse ordinance XML"));
        assert!(!output.exists());
    }
}

#[test]
fn historical_key_mismatch_preserves_outputs_like_python() {
    let pipeline = pipeline_dir().expect("legalize-pipeline checkout is required");
    for serial_tag in [
        "<자치법규일련번호>99999</자치법규일련번호>",
        "<자치법규일련번호/>",
        "",
    ] {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("cache");
        fs::create_dir_all(cache.join("history")).unwrap();
        let bad = SAMPLE_XML.replace("<자치법규일련번호>12345</자치법규일련번호>", serial_tag);
        fs::write(cache.join("history/12345.xml"), bad).unwrap();
        fs::write(cache.join("2000111.xml"), SAMPLE_XML).unwrap();
        let output = temp.path().join("existing");
        fs::create_dir(&output).unwrap();
        let sentinel = output.join("published.md");
        fs::write(&sentinel, "Existing publication").unwrap();
        let python = Command::new(std::env::var("PYTHON").unwrap_or_else(|_| "python".into()))
            .args(["-c", "import sys; from pathlib import Path; from ordinances.import_ordinances import import_from_cache; stats = import_from_cache(Path(sys.argv[1])); assert stats['errors'] == 1 and stats['written'] == 1, stats"])
            .arg(temp.path().join("python"))
            .env("PYTHONPATH", &pipeline)
            .env("LEGALIZE_ORDINANCE_CACHE_DIR", &cache)
            .output().unwrap();
        assert!(
            python.status.success(),
            "{}",
            String::from_utf8_lossy(&python.stderr)
        );
        for mode in [None, Some("--tree"), Some("--validate")] {
            let mut command = Command::new(env!("CARGO_BIN_EXE_ordinance-kr-compiler"));
            command.arg(&cache).arg("-o").arg(&output);
            if let Some(mode) = mode {
                command.arg(mode);
            }
            let result = command.output().unwrap();
            assert!(
                !result.status.success(),
                "accepted {serial_tag} in {mode:?}"
            );
            assert!(String::from_utf8_lossy(&result.stderr).contains("history cache key"));
            assert_eq!(
                fs::read_to_string(&sentinel).unwrap(),
                "Existing publication"
            );
            assert_eq!(fs::read_dir(&output).unwrap().count(), 1);
        }
    }
}

const RECOVERABLE: &str = "<LawService><자치법규기본정보><자치법규ID>101</자치법규ID>
<자치법규일련번호>702</자치법규일련번호><지자체기관명>경상북도 경주시</지자체기관명>
<자치법규명>경주시 예시 조례</자치법규명><자치법규종류>C0001</자치법규종류>
<공포일자>20241227</공포일자><시행일자>20241227</시행일자>
<담당부서명>시민봉사과&lt;/br&gt;테스트중</담당부서명><제개정정보>일부개정</제개정정보>
</자치법규기본정보><조문><조><조문번호>000100</조문번호><조문여부>Y</조문여부>
<조내용><![CDATA[제1조 앞</br>뒤]]></조내용></조></조문>
<개정문><개정문내용><![CDATA[앞]]>
<![CDATA[남겨야 할 내용]]>
<![CDATA[]]></개정문내용></개정문></LawService>";

#[test]
fn recovered_ordinance_metadata_matches_python_without_editing_articles() {
    let (path, expected) = python_reference(RECOVERABLE);
    assert!(expected.contains("시민봉사과</br>테스트중"));
    assert!(expected.contains("앞</br>뒤"));
    let nul = RECOVERABLE.replace("내용]]>", "내용\0\0]]>");
    let dept = RECOVERABLE.replace("&lt;/br&gt;", "</br>");
    for xml in [
        nul.replace("101", "<![CDATA[101]]>")
            .replace("702", "70&#50;"),
        nul.replace("내용\0\0]]>", "내용\0\0]]>&#32;"),
        dept.replace("702", "<![CDATA[702]]>")
            .replace("101", "1&#x30;1"),
        dept.replace(
            "<자치법규기본정보>",
            "<!--<담당부서명>예시</담당부서명>--><자치법규기본정보>",
        ),
        nul,
        dept,
    ] {
        assert_eq!(python_reference(&xml), (path.clone(), expected.clone()));
        assert_modes(&xml, "702", &path, &expected);
    }
}

#[test]
fn invalid_documents_fail_like_python() {
    let pipeline = pipeline_dir().expect("legalize-pipeline checkout is required");
    let nul = RECOVERABLE.replace("내용]]>", "내용\0\0]]>");
    let dept = RECOVERABLE.replace("&lt;/br&gt;", "</br>");
    let cases = [
        dept.replace("시민봉사과", "&#32;"),
        dept.replace("테스트중", "&#9;"),
        dept.replace(
            "</LawService>",
            "<!--<담당부서명>다른</br>이름</담당부서명>--></LawService>",
        ),
        nul.replace("101", "10<t/>1"),
        nul.replace("702", "70&#65;"),
        nul.replace("<![CDATA[남겨야 할 내용", "내용"),
        nul.replace("702", "702</자치법규일련번호><자치법규일련번호>703"),
        nul.replace(
            "</자치법규기본정보>",
            "</자치법규기본정보><자치법규기본정보/>",
        ),
        nul.replace("<조문>", "<자치법규ID>101</자치법규ID><조문>"),
        nul.replace("제1조 앞</br>뒤", " "),
        nul.replace("조내용", "다른본문"),
        nul.replace("</조내용>", "<br/>본문</조내용>"),
        nul.replace("앞</br>뒤", "앞\x05뒤"),
        RECOVERABLE.replace("뒤]]>", "뒤\0\0]]>"),
        RECOVERABLE.replace("내용]]>", "내용\0\0]]>남은 글"),
        RECOVERABLE.replace("내용]]>", "내용\0]]>"),
        RECOVERABLE.replace("내용]]>", "내\0\0용]]>"),
        RECOVERABLE.replace("<개정문>", "<!-- <![CDATA[끝\0\0]]> --><개정문>"),
        RECOVERABLE
            .replace("&lt;/br&gt;", "</br>")
            .replace("담당부서명", "다른항목"),
        RECOVERABLE
            .replace("&lt;/br&gt;", "</br>")
            .replace("자치법규기본정보", "다른위치"),
        RECOVERABLE
            .replace("&lt;/br&gt;", "</br>")
            .replace("702", ""),
        SAMPLE_XML.replace("</자치법규>", ""),
        format!("{}<unfinished>", SAMPLE_XML.replace("</자치법규>", "")),
        format!("{SAMPLE_XML}<extra/>"),
        format!("<extra/>{SAMPLE_XML}"),
        format!("{SAMPLE_XML}unexpected"),
        format!("unexpected{SAMPLE_XML}"),
        format!("{SAMPLE_XML}<![CDATA[ ]]>"),
        String::new(),
    ];
    for xml in cases {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("cache");
        fs::create_dir(&cache).unwrap();
        let input = cache.join("12345.xml");
        fs::write(&input, &xml).unwrap();
        let python = Command::new(std::env::var("PYTHON").unwrap_or_else(|_| "python".into()))
            .args(["-c", "import sys; from ordinances.converter import parse_ordinance_xml; parse_ordinance_xml(open(sys.argv[1]).read())"])
            .arg(&input)
            .env("PYTHONPATH", &pipeline)
            .output().unwrap();
        assert!(!python.status.success(), "Python accepted {xml}");
        for mode in [None, Some("--tree"), Some("--validate")] {
            let output = temp.path().join("output");
            let mut command = Command::new(env!("CARGO_BIN_EXE_ordinance-kr-compiler"));
            command.arg(&cache).arg("-o").arg(&output);
            if let Some(mode) = mode {
                command.arg(mode);
            }
            let result = command.output().unwrap();
            assert!(!result.status.success(), "Rust accepted {xml} in {mode:?}");
            assert!(!output.exists());
        }
    }
}

#[test]
fn source_defects_match_python_in_all_modes() {
    let pipeline = pipeline_dir().expect("legalize-pipeline checkout is required");
    for (serial, fixture) in [
        ("2175357", "upstream-2175357.xml"),
        ("2169079", "upstream-2169079.xml"),
        ("2169057", "upstream-2169057.xml"),
        ("2170713", "upstream-2170713.xml"),
        ("2178401", "upstream-2178401.xml"),
        ("2178653", "upstream-2178653.xml"),
        ("2178653", "upstream-2178653-20261018.xml"),
        ("2178653", "upstream-2178653-20261023.xml"),
    ] {
        let xml = fs::read_to_string(pipeline.join(format!("tests/fixtures/ordinances/{fixture}")))
            .unwrap();
        assert_source_preservation(&xml, serial);
    }
    let duplicate = "<조><조문번호>000100</조문번호><조문여부>Y</조문여부><조내용>  제1조 · &amp; &lt;개정&gt;\n```\n# 제목\n[참조](주소)  \n</조내용></조>";
    assert_source_preservation(
        &SAMPLE_XML.replace("</자치법규>", &format!("{duplicate}</자치법규>")),
        "12345",
    );
    assert_source_preservation(
        &SAMPLE_XML.replace("제1조(목적)", "제1조 제1조\n2(목적)"),
        "12345",
    );
}

fn assert_source_preservation(xml: &str, serial: &str) {
    let (path, expected) = python_reference(xml);
    assert!(expected.contains("원문오류:"));
    assert_modes(xml, serial, &path, &expected);
}

fn assert_modes(xml: &str, serial: &str, path: &str, expected: &str) {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    fs::create_dir(&cache).unwrap();
    fs::write(cache.join(format!("{serial}.xml")), xml).unwrap();
    for mode in [None, Some("--tree"), Some("--validate")] {
        let output = temp
            .path()
            .join(mode.unwrap_or("bare").trim_start_matches("--"));
        let mut command = Command::new(env!("CARGO_BIN_EXE_ordinance-kr-compiler"));
        command.arg(&cache).arg("-o").arg(&output);
        if let Some(mode) = mode {
            command.arg(mode);
        }
        let result = command.output().unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        if mode == Some("--validate") {
            assert!(!output.exists());
            continue;
        }
        let actual = if mode == Some("--tree") {
            fs::read_to_string(output.join(path)).unwrap()
        } else {
            let blob = Command::new("git")
                .arg("--git-dir")
                .arg(&output)
                .arg("show")
                .arg(format!("HEAD:{path}"))
                .output()
                .unwrap();
            assert!(blob.status.success());
            String::from_utf8(blob.stdout).unwrap()
        };
        assert_eq!(actual, expected, "serial={serial} mode={mode:?}");
    }
}

#[test]
fn source_defect_repeal_preserves_text_in_deletion_commit() {
    let duplicate = "<조><조문번호>000100</조문번호><조문여부>Y</조문여부><조내용>제1조 중복 원문</조내용></조>";
    let xml = SAMPLE_XML
        .replace("일부개정", "폐지")
        .replace("</자치법규>", &format!("{duplicate}</자치법규>"));
    let (path, markdown) = python_reference(&xml);
    let source = &markdown[markdown
        .find("> 원천 XML의 조문 구조에 오류가 있습니다.")
        .unwrap()..];
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    fs::create_dir(&cache).unwrap();
    fs::write(cache.join("12345.xml"), xml).unwrap();
    let output = temp.path().join("out.git");
    let result = Command::new(env!("CARGO_BIN_EXE_ordinance-kr-compiler"))
        .arg(cache)
        .arg("-o")
        .arg(&output)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let log = Command::new("git")
        .arg("--git-dir")
        .arg(&output)
        .args(["log", "-1", "--format=%B"])
        .output()
        .unwrap();
    assert!(log.status.success());
    assert!(
        String::from_utf8(log.stdout)
            .unwrap()
            .trim_end()
            .ends_with(source.trim_end())
    );
    let tree = Command::new("git")
        .arg("--git-dir")
        .arg(output)
        .args(["ls-tree", "-r", "HEAD", "--", &path])
        .output()
        .unwrap();
    assert!(tree.status.success() && tree.stdout.is_empty());
}

#[test]
fn incremental_python_collision_matches_fresh_rust_tree() {
    let pipeline = pipeline_dir().expect("legalize-pipeline checkout is required");
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    let python_repo = temp.path().join("python");
    let rust_tree = temp.path().join("rust");
    fs::create_dir_all(cache.join("history")).unwrap();
    fs::write(cache.join("history/12345.xml"), SAMPLE_XML).unwrap();
    fs::write(
        cache.join("history/12346.xml"),
        SAMPLE_XML
            .replace("2000111", "2000112")
            .replace("12345", "12346"),
    )
    .unwrap();
    let script = r#"
import json, subprocess, sys
from pathlib import Path
from ordinances.import_ordinances import import_from_cache
repo = Path(sys.argv[1])
subprocess.run(['git', 'init', '-b', 'main', str(repo)], check=True, capture_output=True)
for key, value in [('user.name', 'Test'), ('user.email', 'test@example.invalid')]:
    subprocess.run(['git', '-C', str(repo), 'config', key, value], check=True)
subprocess.run(['git', '-C', str(repo), 'commit', '--allow-empty', '-m', 'initial'], check=True, capture_output=True)
for serial in ['12345', '12346']:
    stats = import_from_cache(repo, commit=True, serials=[serial])
    assert stats['committed'] == 1 and stats['errors'] == 0, stats
print(json.dumps({str(p.relative_to(repo)): p.read_text() for p in repo.rglob('본문.md')}))
"#;
    let python = Command::new(std::env::var("PYTHON").unwrap_or_else(|_| "python".into()))
        .args(["-c", script])
        .arg(&python_repo)
        .env("PYTHONPATH", pipeline)
        .env("LEGALIZE_ORDINANCE_CACHE_DIR", &cache)
        .output()
        .unwrap();
    assert!(
        python.status.success(),
        "{}",
        String::from_utf8_lossy(&python.stderr)
    );
    let expected: BTreeMap<String, String> = serde_json::from_slice(&python.stdout).unwrap();
    assert_eq!(expected.len(), 2);
    let rust = Command::new(env!("CARGO_BIN_EXE_ordinance-kr-compiler"))
        .arg(&cache)
        .arg("--tree")
        .arg("-o")
        .arg(&rust_tree)
        .output()
        .unwrap();
    assert!(
        rust.status.success(),
        "{}",
        String::from_utf8_lossy(&rust.stderr)
    );
    for (path, markdown) in expected {
        assert_eq!(fs::read_to_string(rust_tree.join(path)).unwrap(), markdown);
    }
}
