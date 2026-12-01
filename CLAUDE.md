# GA4 구매 전환 대시보드 (제품팀)

GA4 공개 데이터 → BigQuery·dbt·Airflow(로컬 Docker) → 품질 게이트 통과한 날만 정적 HTML을 GitHub Pages에 매일 07:00 게시.

## 원칙
- 운영 기간 2020-11-30~2021-01-24만 다룬다. 기간 밖 내용은 포트폴리오에 넣지 않는다.
- 데이터를 지어내지 않는다. 시뮬레이션은 반드시 표시한다.
- 지표 정의는 docs/02를 따른다. 게이트를 우회하지 않는다.
- 정적 HTML 유지(React 안 씀), 클라우드 이전 안 함.

## 운영
- docker 경로: /Applications/Docker.app/Contents/Resources/bin
- .env 수정 후 GA4_GO_LIVE_DATE 확인. 토큰은 Contents 쓰기 권한 필요.
- 시험은 target=test 먼저. dbt는 run→test.

## 할 일
12/15 최종 검증(라이브 12/2~12/15, DAG ga4_conversion_daily), 문서·포트폴리오 일괄 수정.
