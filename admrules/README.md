# admrule-kr-compiler

[legalize-kr/legalize-pipeline]으로 만들어진 `.cache/admrule` 연혁 XML 캐시를
git history DB로 바꿔주는 컴파일러입니다. 이 프로그램은 국가법령정보센터 API를
직접 호출하지 않고, 이미 존재하는 캐시만 입력으로 받습니다.

[legalize-kr/legalize-pipeline]: https://github.com/legalize-kr/legalize-pipeline

## 사용법

```bash
admrule-kr-compiler <input_cache_dir> [-o <output_git_dir>] [--validate] [--manifest <path>]
```

기본 출력 경로는 `./output.git`입니다. 결과물은 bare repo이므로 내용을 보려면
clone해서 확인하면 됩니다.

```bash
admrule-kr-compiler ../.cache/admrule
git clone ./output.git ./admrule-kr
cd admrule-kr
```

출력 bare repo 경로를 직접 지정할 수도 있습니다.

```bash
admrule-kr-compiler ../.cache/admrule -o ./another.git
```

저장소를 쓰기 전에 캐시 상태만 JSON으로 확인하려면 `--validate`를 사용합니다.
빌드 결과의 `HEAD`와 엔트리 수는 `--manifest <path>`로 기록할 수 있습니다.
매니페스트의 `entries_total`은 개별 발령과 최종 현행 트리에 적용할 파일 변경을 합한 처리 항목 수입니다. 완료 로그의 발령 수는 원천 일련번호별 이력 커밋만 셉니다.
기존 Markdown tree 디렉토리 출력이 필요하면 `--tree`를 사용합니다.

```bash
admrule-kr-compiler ../.cache/admrule --tree -o ./admrule-tree
```

원본 XML은 그대로 보존합니다. `AdmRulService/별표/별표단위/별표제목` 전체가
NUL 문자로만 채워진 CDATA일 때만 Python 수집기와 동일하게 빈 제목으로 읽습니다.
다른 위치의 NUL이나 정상 문자와 섞인 NUL은 오류로 처리합니다.

## 발행 이력이 있는 저장소의 재빌드

기존 발령과 일련번호가 같은 XML이 정정되면 새 캐시만으로 만든 이력에서 발령 당시의 본문이 달라질 수 있습니다.
운영 저장소의 재빌드 후보는 `legalize-pipeline`의 `admrules.update --commit --review-dir` 경로에서 만듭니다.
이 경로는 컴파일러가 만든 기존 저장소의 발령별 본문, 메시지와 시각을 유지하고, 새 발령을 발령일순으로 삽입합니다.
현행 선택은 마지막 트리에 한 번 반영합니다. 동등성 테스트에서 이 트리를 최신 XML로 빌드한 Rust 결과와 대조합니다.
파이프라인은 공개본의 별도 복제본에서 후보 번들을 복원해 커밋과 Git 객체 연결을 검증합니다.
발행을 보류하면 후보를 업로드한 뒤 일일 작업을 실패로 표시합니다. 후보는 자동 발행하지 않습니다.

## 동작 방식

2-pass로 동작합니다.

1. `{cache_dir}/*.xml`의 행정규칙 메타데이터와 본문을 읽어 revision entry를 만듭니다.
2. 원천의 `상위부처명`, `소관부처명`, `담당부서기관명`을 정규화해 저장소
   기관 경로를 결정합니다.
3. 경로 충돌 규칙을 적용해 출력 파일 경로를 확정합니다.
   - 기본 경로: `{기관경로...}/{행정규칙종류}/{행정규칙명}/본문.md`
   - 충돌 시: 행정규칙명에 `발령번호`, `행정규칙일련번호` 또는 두 값을 조합한
     접미사를 붙입니다.
4. 같은 행정규칙의 이력 identity는 `행정규칙ID`입니다. 값이 없을 때만
   `행정규칙일련번호`로 fallback합니다.
5. entry를 다음 순서로 정렬합니다.
   - `발령일자 asc`
   - `행정규칙일련번호 asc (numeric)`
   - `출력 경로 asc`
6. 정렬된 순서대로 Markdown과 commit message를 만들고 commit을 작성합니다.
   같은 identity의 개정으로 경로가 바뀌면 이전 경로의 파일을 함께 삭제합니다.
   폐지 코드 `200404`, `200410`은 해당 identity의 최신 경로를 삭제합니다.
   앞선 본문이 없는 독립 폐지는 파일 변경 없이 발령 이력에 기록합니다.
   `폐지제정`(`200407`)은 새 본문을 남깁니다.
7. 전체 Git 재빌드에는 `current_snapshot.json`이 필요합니다. 원천 API가 선택한
   현행판이 최종 HEAD에 남으며 시행 예정판도 발령일순 이력에 보존합니다.
   발령 이력의 마지막 트리와 현행 선택이 다르면 전체 차이를 목록 관측일의 단일 빌드 커밋으로 반영합니다.
   재빌드에 앞서 기존 저장소와 별도의 출력 경로를 지정합니다.
   필요한 상세 XML이 없거나 ID가 맞지 않으면 빌드를 중단합니다.
   `required_body_ids`에 기록된 현행 규칙의 본문과 원문 첨부가 모두 없을 때도 출력 생성 전에 중단합니다.

`current_snapshot.json`은 `admrules.fetch_cache`가 만드는 캐시 계약입니다.
`schema_version: 1`, 관측일 `observed_on`, ID별 일련번호 `rules`를 포함합니다.
목록에는 없지만 상세 API가 현행으로 확인한 자료는 `supplemental`에 근거를 남기고 보존합니다.
If the current list omits a rule, the pipeline probes its live detail.
An explicit no-result response adds `live_detail_no_result` to `excluded`.
The compiler preserves that revision in publication history and omits it from HEAD according to `rules`.
This exclusion does not establish legal repeal. The pipeline retries the detail on later runs.
`required_body_ids`는 본문 보존이 필요한 현행 ID 목록입니다. Python과 Rust가 같은 조건을 검사합니다.
이 필드가 없는 옛 스냅샷도 읽을 수 있지만, 복구 전에는 파이프라인으로 스냅샷을 다시 생성해야 합니다.
온라인 파이프라인은 게시 본문과 캐시가 다르면 원문을 다시 확인합니다. 오프라인 컴파일러는 API를 호출하지 않습니다.
목록에서 사라진 과거 XML은 `retired/`에 보관하며 컴파일 대상에 포함합니다.
Python과 Rust의 오프라인 빌드는 보관한 XML 전체를 대상으로 합니다.
기존 공개 저장소의 주말 갱신은 게시 이력을 보존하고 원천 목록이나 검증된 현행 선택에 있는 판본만 새로 추가합니다.
캐시에만 있는 미게시 판본은 검토 보고서의 `unlisted_unpublished_serials`에서 확인합니다.
동일 일련번호가 두 위치에 있으면 활성 캐시를 우선합니다.
YAML 문자열은 길이 때문에 줄을 나누지 않습니다. 줄바꿈과 제어 문자는
큰따옴표 문자열 안에서 이스케이프하며, Python과 같은 값과 바이트를 보존합니다.
전체 Git 재빌드에는 현행 목록이 필요합니다. 옛 캐시는 먼저 파이프라인으로 갱신합니다.
목록 없는 XML의 트리 렌더링 또는 `--limit` 표본은 발령순 이력을 보여줍니다.
원천 상세의 `현행여부=N`에는 폐지일이 없으므로 이 값으로 삭제 커밋을 만들지 않습니다.

## 출력 특성

- 매 실행마다 fresh bare repo를 새로 만듭니다.
- branch는 `main`입니다.
- `HEAD`는 현행 스냅샷입니다. 폐지 전 본문은 Git history에 남습니다.
- 결과 저장소의 루트 `README.md`는 [`assets/README.md`](assets/README.md)를 사용합니다.
- commit author/committer는 `legalize-kr-bot <bot@legalize.kr>`입니다.
- commit timestamp는 발령일자 기준 KST `12:00:00`입니다.
- `1970-01-01` 이전 날짜 또는 잘못된 날짜는 epoch 이전 commit을 피하기 위해 clamp합니다.

## 개발

```bash
# test
cargo test

# format
cargo fmt

# lint
cargo clippy

# release build
cargo build --release
```

&nbsp;

---

*admrule-kr-compiler* is primarily distributed under the terms of both the
[Apache License (Version 2.0)] and the [MIT license].

[MIT license]: ../LICENSE-MIT
[Apache License (Version 2.0)]: ../LICENSE-APACHE

원천이 본문 대신 `첨부파일명`과 `첨부파일링크`로 제공하는 문서는 원문 첨부를 보존합니다.
이 경우 `본문출처`는 `attachment-only`이며 Markdown 본문에도 원문 링크를 표시합니다.
본문 전체가 첨부파일 버튼을 누르라는 안내인 경우에도 원문 링크가 있어야 본문 보존 조건을 충족합니다. 안내와 함께 실제 조문이 있으면 본문을 유지합니다.
별표만 있는 경우에는 본문 보존 조건을 충족하지 않습니다.
