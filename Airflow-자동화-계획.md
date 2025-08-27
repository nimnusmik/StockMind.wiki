
#### 1. Airflow 자동화 계획
Airflow를 사용해 매일 댓글을 크롤링하고 DB로 마이그레이션하는 워크플로를 구성합니다. 전체 파이프라인은 다음과 같은 태스크로 구성됩니다:

- **태스크 1: 크롤링** (`crawler.py` 기반)
  - 매일 야후 파이낸스에서 8개 주식 티커의 댓글을 수집.
  - 증분 크롤링: 마지막 수집 타임스탬프 이후의 댓글만 수집 (DB에서 `comment_time` 확인).
  - 결과: 날짜별 CSV 파일 생성 (예: `/app/data/AAPL_comments_20250827.csv`).
- **태스크 2: DB 마이그레이션** (`migrate_csv_to_db.py` 기반)
  - 당일 생성된 CSV 파일을 읽어 PostgreSQL에 upsert.
  - 중복 방지: `stock_symbol`, `comment_time`, `comment_hash`로 고유성 보장.
- **태스크 3: 데이터 검증** (신규 구현)
  - DB에 삽입된 데이터의 무결성 확인 (예: 댓글 수, NULL 값 체크).
- **미래 확장: 모델링 태스크** 
  - DB에서 데이터 쿼리 → 전처리 → ML 모델 학습/배포 (예: 감성 분석 모델).
  - Airflow의 `PythonOperator` 또는 `KubernetesPodOperator`로 구현 가능.

**스케줄링**:
- 매일 오전 9시(KST) 실행 (`schedule_interval='0 9 * * *'`).
- 증분 크롤링을 위해 DB에서 마지막 `comment_time`을 확인해 최신 댓글만 수집.

**환경**:
- Airflow 배포: Docker Compose로 로컬 테스트, 프로덕션은 AWS MWAA 또는 GCP Composer.
- 기존 `docker-compose.yml`에 Airflow 서비스 추가.
- Playwright 의존성 유지, DB 연결은 Airflow Connections로 관리.

---

#### 2. 주요 유의점 및 최적화 포인트
코드를 검토하며 발견한 잠재적 문제와 자동화 시 고려해야 할 사항입니다.

##### 2.1 크롤링 관련
- **증분 크롤링 필요**:
  - 현재 `cutoff_date`는 고정값(2025-08-01). 매일 실행 시 중복 데이터를 크롤링할 가능성 있음.
  - **해결**: DB에서 각 티커의 마지막 `comment_time`을 조회해 동적으로 `cutoff_date` 설정.
  - `crawler.py`의 `collect_comments_optimized`에서 `cutoff_date`를 동적으로 주입.
- **IP 차단/율 제한**:
  - Playwright로 헤드리스 브라우저 사용 시 Yahoo가 봇 탐지 가능.
  - 현재 `user_agents`와 `proxy_list`(주석 처리됨)로 대응 중이지만, 프록시 실제 사용 권장.
  - **해결**: `proxy_list` 활성화 및 회전 프록시 서비스(예: BrightData, Oxylabs) 사용.
  - 요청 간 지연(`random.uniform(3, 7)`)은 적절하나, 페이지네이션 시 더 긴 대기 추가 고려.
- **사이트 구조 변경**:
  - Yahoo Finance의 HTML 구조 변경 시 `wait_for_comments_frame`, `sort_comments_by_newest` 등이 실패 가능.
  - **해결**: Airflow 태스크에 실패 알림(Slack/Email) 설정 및 정기 테스트.
- **성능**:
  - 8개 티커 순차 처리로 시간 소요 큼 (1개 티커당 약 1~2분 추정 → 총 8~16분).
  - **해결**: `crawl_all_stocks`를 병렬화 (Airflow의 `SubDagOperator` 또는 `TaskGroup` 사용).
- **에러 핸들링**:
  - 네트워크 에러, 타임아웃 등에 대한 재시도 로직은 있지만, Airflow의 `retries`로 보강 가능.
  - **해결**: `PythonOperator`에 `retries=3`, `retry_delay=timedelta(minutes=5)` 설정.

##### 2.2 DB 마이그레이션 관련
- **중복 데이터 처리**:
  - 현재 `comment_hash`로 중복 방지. 이 로직은 적절하지만, CSV 파일이 이미 처리된 경우 재처리 방지 필요.
  - **해결**: 처리된 CSV 파일 목록을 DB 테이블(`processed_files`)에 저장해 중복 마이그레이션 방지.
- **성능**:
  - `execute_batch`로 벌크 insert는 효율적이지만, 대량 데이터(예: 티커당 10,000 댓글) 시 부하 가능.
  - **해결**: CSV를 Parquet으로 변경하면 디스크/메모리 효율 up. DB 인덱스(`idx_stock_time`)는 적절.
- **DB 연결 관리**:
  - 현재 `db_config`가 하드코딩. Airflow 환경에서는 보안 문제.
  - **해결**: Airflow Connections로 DB 인증 정보 관리 (`airflow connections add`).

##### 2.3 Airflow 관련
- **의존성 관리**:
  - Playwright 설치가 복잡 (Docker 이미지에 포함됨). Airflow 컨테이너에서도 동일 이미지 사용.
  - **해결**: `Dockerfile`을 Airflow용으로 수정해 Playwright 포함.
- **스케줄링 안정성**:
  - 시장 휴일(예: 주말)에도 실행되지만, Yahoo Finance 댓글이 적을 수 있음.
  - **해결**: `depends_on_past=False`로 각 실행 독립적으로 설정.
- **모니터링**:
  - 크롤링 실패/데이터 이상 시 즉시 알림 필요.
  - **해결**: Airflow의 `EmailOperator` 또는 `SlackWebhookOperator`로 알림 설정.
- **로그 관리**:
  - 현재 `logger.py`로 파일 로그 잘 관리 중. Airflow 로그와 통합 필요.
  - **해결**: Airflow의 기본 로깅과 `logger.py` 병행 사용, 로그 디렉토리 공유.

##### 2.4 미래 모델링 확장
- **ML 파이프라인**:
  - 댓글 데이터를 감성 분석/토픽 모델링 등에 활용할 가능성.
  - **계획**: Airflow DAG에 `PythonOperator`로 전처리 및 학습 태스크 추가.
  - MLflow 또는 SageMaker로 모델 관리/배포 고려.
- **데이터 준비**:
  - DB에서 최신 댓글 쿼리 → 전처리(예: 토큰화, 정규화) → 학습/예측.
  - **해결**: 별도 테이블(`processed_comments`)로 전처리 결과 저장.
- **확장성**:
  - 대규모 데이터 시 Airflow 단독으론 한계. KubernetesPodOperator로 컨테이너화된 ML 태스크 실행.
  - **대안**: Dagster로 전환하면 데이터 중심 파이프라인 관리 쉬움.

##### 2.5 대안 제안
- **AWS Lambda + EventBridge**:
  - 서버리스로 크롤링/마이그레이션 실행. S3에 CSV 저장 후 Glue로 DB 적재.
  - 장점: 관리 부담 적음, ML 파이프라인(SageMaker)과 통합 쉬움.
  - 단점: Playwright 실행이 복잡 (Lambda에 Playwright 설치 어려움).
- **Dagster**:
  - Airflow보다 데이터 중심, ML 파이프라인에 적합. 코드가 Pythonic하고 디버깅 쉬움.
  - 단점: Airflow만큼 커뮤니티 크지 않음.
- **Cron + EC2**:
  - 간단하지만 확장성/모니터링 부족. ML 추가 시 관리 복잡.
- **권장**: Airflow 유지. ML 확장 시 Dagster로 마이그레이션 검토.

---

#### 3. Airflow 적용 시 코드 수정 방향
아래는 코드 수정 및 Airflow DAG 구현의 주요 방향입니다. 구체적 코드는 다음 답변에서 제공하겠습니다.

1. **crawler.py 수정**:
   - `cutoff_date` 동적 설정: DB에서 `MAX(comment_time)` 조회.
   - 병렬 처리 지원: `crawl_stock_comments`를 독립 함수로 분리해 병렬 실행 가능.
   - Airflow 환경 변수 사용: `output_dir`, `logs_base_dir`를 `os.getenv`로.
   - 에러 핸들링 강화: Playwright 타임아웃/네트워크 에러 재시도 로직 추가.

2. **migrate_csv_to_db.py 수정**:
   - 처리된 CSV 추적: `processed_files` 테이블 생성 및 체크.
   - Airflow Connections로 DB 설정 관리.
   - 날짜별 CSV만 처리: `os.listdir` 필터링 강화 (예: `*_20250827.csv`).

3. **새 Airflow DAG 구현**:
   - `DAG` 정의: `schedule_interval='0 9 * * *'`, `catchup=False`.
   - 태스크: `crawl_task` → `migrate_task` → `validate_task`.
   - 병렬 크롤링: `TaskGroup`으로 각 티커별 태스크 분리.
   - 알림: `SlackWebhookOperator`로 실패 알림.

4. **Docker Compose 수정**:
   - Airflow 서비스 추가: `apache/airflow:2.9.3` 이미지 기반.
   - Playwright 의존성 설치: `Dockerfile`에 `playwright install` 추가.
   - 볼륨 공유: `data`, `logs` 디렉토리 Airflow와 공유.

5. **테스트 및 배포**:
   - 로컬 테스트: `docker-compose up`으로 Airflow 실행, DAG 테스트.
   - 프로덕션: AWS MWAA로 배포, Secrets Manager로 DB cred 관리.
   - CI/CD: GitHub Actions으로 코드 푸시 시 DAG 업데이트.

---

#### 4. 질문 및 다음 단계
코드가 잘 작성되어 있어 Airflow 적용이 비교적 간단할 것 같습니다. 다음 답변에서 **구체적인 Airflow DAG 코드**와 수정된 `crawler.py`, `migrate_csv_to_db.py`, `docker-compose.yml`을 제공하겠습니다. 추가로 확인하고 싶은 점이 있으면 말씀해주세요:

- Airflow 외의 특정 대안(Dagster, AWS Lambda 등)을 더 자세히 알아보고 싶나요?
- ML 파이프라인의 구체적 요구사항(예: 감성 분석, 특정 모델)이 있나요?
- 프록시 설정(`proxy_list`)을 활성화할 계획인가요?
- Airflow 배포 환경(로컬 vs 클라우드)을 구체적으로 알려주시면 설정에 반영하겠습니다.

코드를 바로 수정해달라고 하시면, 위 계획 기반으로 수정된 코드와 DAG를 제공하겠습니다!