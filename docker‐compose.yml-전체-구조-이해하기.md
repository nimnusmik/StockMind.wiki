## 📋 전체 시스템 개요

이 시스템은 **Apache Airflow**라는 워크플로우 관리 도구를 Docker로 실행하는 환경입니다.
- **목적**: 데이터 파이프라인을 스케줄링하고 모니터링
- **구성**: 4개의 컨테이너가 협력하여 하나의 완전한 시스템 구성
- **네트워크**: 모든 컨테이너가 같은 가상 네트워크에서 통신
---

## 현재 docker-compose.yml

```services:
  db:
    image: postgres:15
    environment:
      POSTGRES_USER: user
      POSTGRES_PASSWORD: password
    ports:
      - "5432:5432"
    volumes:
      - postgres_data:/var/lib/postgresql/data
      - ./init_db.sql:/docker-entrypoint-initdb.d/init_db.sql
    restart: unless-stopped
    networks:
      - stockmind-network
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U user -d airflow"]
      interval: 5s
      timeout: 5s
      retries: 10

  airflow-webserver:
    build: .
    depends_on:
      db:
        condition: service_healthy
      airflow-scheduler:
        condition: service_started
    environment:
      - AIRFLOW__CORE__EXECUTOR=LocalExecutor
      - AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://user:password@db:5432/airflow
      - AIRFLOW__CORE__LOAD_EXAMPLES=False
      - AIRFLOW_VERSION=2.9.3
    volumes:
      - ./dags:/opt/airflow/dags
      - ./logs:/opt/airflow/logs
      - ./src:/opt/airflow/src
    ports:
      - "8080:8080"
    command: webserver
    restart: unless-stopped
    networks:
      - stockmind-network

  airflow-scheduler:
    build: .
    depends_on:
      db:
        condition: service_healthy
    environment:
      - AIRFLOW__CORE__EXECUTOR=LocalExecutor
      - AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://user:password@db:5432/airflow
      - AIRFLOW__CORE__LOAD_EXAMPLES=False
      - LOGS_DIR=/opt/airflow/logs
      - AIRFLOW_VERSION=2.9.3
    volumes:
      - ./dags:/opt/airflow/dags
      - ./logs:/opt/airflow/logs
      - ./src:/opt/airflow/src
    command: >
      bash -c "airflow db init && airflow scheduler"
    restart: unless-stopped
    networks:
      - stockmind-network

  airflow-init:
    build: .
    depends_on:
      db:
        condition: service_healthy
    environment:
      - AIRFLOW__CORE__EXECUTOR=LocalExecutor
      - AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://user:password@db:5432/airflow
      - AIRFLOW__CORE__LOAD_EXAMPLES=False
      - AIRFLOW_VERSION=2.9.3
    volumes:
      - ./dags:/opt/airflow/dags
      - ./logs:/opt/airflow/logs
      - ./src:/opt/airflow/src
    command: >
      bash -c "sleep 10 && airflow db init && airflow connections add 'postgres_default' --conn-type 'postgres' --conn-host 'db' --conn-login 'user' --conn-password 'password' --conn-port '5432' --conn-schema 'stockmind'"
    restart: unless-stopped
    networks:
      - stockmind-network

volumes:
  postgres_data:

networks:
  stockmind-network:
    driver: bridge

```




---

## 🗄️ 1. db 서비스 (PostgreSQL 데이터베이스)

### 기본 설정
```yaml
db:
    image: postgres:15
```
**실제 동작**:
- Docker Hub에서 `postgres:15` 이미지 다운로드
- 약 300MB 크기의 PostgreSQL 15 버전 설치
- 리눅스 기반 컨테이너에 PostgreSQL 서버 실행

### 환경 변수 설정
```yaml
environment:
    POSTGRES_USER: user
    POSTGRES_PASSWORD: password
```
**실제 동작**:
- 컨테이너 시작 시 PostgreSQL 초기화 스크립트 실행
- `user`라는 슈퍼유저 계정 생성
- 비밀번호 `password`로 설정
- 기본적으로 `user` 이름의 데이터베이스도 자동 생성

### 포트 매핑
```yaml
ports:
    - "5432:5432"
```
**실제 동작**:
- 호스트(내 컴퓨터)의 5432번 포트 ← 연결 → 컨테이너의 5432번 포트
- 외부에서 `localhost:5432`로 접속하면 컨테이너 내부의 PostgreSQL에 연결
- TCP 프로토콜을 통한 양방향 통신 설정

### 볼륨 마운트
```yaml
volumes:
    - postgres_data:/var/lib/postgresql/data
    - ./init_db.sql:/docker-entrypoint-initdb.d/init_db.sql
```
**실제 동작**:

**1번째 볼륨**: `postgres_data:/var/lib/postgresql/data`
- Docker가 관리하는 영구 볼륨 생성
- 컨테이너가 삭제되어도 데이터 보존
- 실제 위치: `/var/lib/docker/volumes/postgres_data/_data`
- 테이블, 인덱스, 로그 파일 등 모든 DB 데이터 저장

**2번째 볼륨**: `./init_db.sql:/docker-entrypoint-initdb.d/init_db.sql`
- 현재 디렉토리의 `init_db.sql` 파일을 컨테이너 내부로 복사
- PostgreSQL 초기화 시 자동 실행되는 디렉토리에 배치
- 테이블 생성, 초기 데이터 삽입 등의 SQL 명령 실행

### 재시작 정책
```yaml
restart: unless-stopped
```
**실제 동작**:
- 컨테이너가 비정상 종료되면 자동 재시작
- Docker 데몬 재시작 시에도 자동 실행
- 사용자가 명시적으로 `docker stop`하기 전까지 계속 재시작

### 네트워크
```yaml
networks:
    - stockmind-network
```
**실제 동작**:
- `stockmind-network`라는 가상 네트워크에 참여
- 같은 네트워크의 다른 컨테이너와 내부 DNS로 통신
- `db:5432`라는 호스트명으로 다른 서비스들이 접근 가능

### 헬스체크
```yaml
healthcheck:
    test: ["CMD-SHELL", "pg_isready -U user -d airflow"]
    interval: 5s
    timeout: 5s
    retries: 10
```
**실제 동작**:
- **5초마다** `pg_isready` 명령 실행
- 사용자 `user`로 `airflow` 데이터베이스 연결 테스트
- 실패 시 최대 **10번** 재시도
- 각 테스트는 **5초** 안에 완료되어야 함
- 성공하면 상태: `healthy`, 실패하면 `unhealthy`

---

## 🌐 2. airflow-webserver 서비스 (웹 인터페이스)

### 이미지 빌드
```yaml
build: .
```
**실제 동작**:
- 현재 디렉토리의 `Dockerfile` 읽기
- 새로운 Docker 이미지 빌드 과정:
  1. 기본 이미지 (보통 `apache/airflow:2.9.3`) 다운로드
  2. 추가 패키지 설치
  3. 설정 파일 복사
  4. 권한 설정
- 빌드된 이미지로 컨테이너 실행

### 의존성 설정
```yaml
depends_on:
    db:
        condition: service_healthy
    airflow-scheduler:
        condition: service_started
```
**실제 동작**:

**db 의존성**:
- `db` 서비스의 헬스체크가 `healthy` 상태가 될 때까지 대기
- PostgreSQL이 완전히 준비된 후에만 웹서버 시작

**airflow-scheduler 의존성**:
- 스케줄러 컨테이너가 시작된 후 웹서버 시작
- 스케줄러의 헬스 상태는 확인하지 않고, 단순히 시작만 확인

### 환경 변수 상세
```yaml
environment:
    - AIRFLOW__CORE__EXECUTOR=LocalExecutor
    - AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://user:password@db:5432/airflow
    - AIRFLOW__CORE__LOAD_EXAMPLES=False
    - AIRFLOW_VERSION=2.9.3
```
**실제 동작**:

**EXECUTOR 설정**:
- `LocalExecutor`: 로컬 프로세스로 작업 실행
- 대안: `CeleryExecutor` (분산 처리), `SequentialExecutor` (순차 처리)
- 로컬에서는 멀티프로세싱으로 병렬 처리 가능

**DATABASE 연결**:
- 프로토콜: `postgresql+psycopg2`
- 접속 정보: `user:password@db:5432/airflow`
- `db`는 Docker 네트워크 내부의 호스트명
- 연결 풀 생성하여 효율적인 DB 연결 관리

**LOAD_EXAMPLES**:
- `False`: Airflow 예제 DAG들을 로드하지 않음
- 깨끗한 환경으로 시작

### 볼륨 마운트 상세
```yaml
volumes:
    - ./dags:/opt/airflow/dags
    - ./logs:/opt/airflow/logs
    - ./src:/opt/airflow/src
```
**실제 동작**:

**./dags 마운트**:
- 호스트의 `./dags` 디렉토리 ← 실시간 동기화 → 컨테이너의 `/opt/airflow/dags`
- Python 파일로 작성된 워크플로우 정의(DAG) 파일들 저장
- 파일 변경 시 자동으로 Airflow에 반영

**./logs 마운트**:
- 모든 작업 실행 로그를 호스트에 저장
- 디버깅과 모니터링에 필수적
- 로그 파일은 날짜별/DAG별로 구조화되어 저장

**./src 마운트**:
- 사용자 정의 Python 모듈, 유틸리티 함수 등
- DAG에서 import하여 사용할 커스텀 코드

### 포트와 명령
```yaml
ports:
    - "8080:8080"
command: webserver
```
**실제 동작**:
- 포트 8080으로 Flask 기반 웹 애플리케이션 실행
- 웹 인터페이스 제공: DAG 목록, 실행 상태, 로그 뷰어, 설정 등
- `airflow webserver` 명령으로 Gunicorn WSGI 서버 시작

---

## ⏰ 3. airflow-scheduler 서비스 (작업 스케줄러)

### 초기화 명령
```yaml
command: >
    bash -c "airflow db init && airflow scheduler"
```
**실제 동작**:

**Step 1**: `airflow db init`
- PostgreSQL에 Airflow 시스템 테이블 생성:
  - `dag`: DAG 메타데이터
  - `task_instance`: 작업 실행 기록
  - `dag_run`: DAG 실행 기록
  - `connection`: 외부 시스템 연결 정보
  - `variable`: 환경 변수
- 기본 사용자 계정 생성 (admin/admin)

**Step 2**: `airflow scheduler`
- **DAG 파싱**: `/opt/airflow/dags` 디렉토리 스캔
- **스케줄 계산**: cron 표현식, 간격 기반 스케줄링
- **태스크 큐잉**: 실행 가능한 태스크를 실행 대기열에 추가
- **실행 모니터링**: 태스크 상태 추적 및 업데이트

### 스케줄러 동작 원리
**실제 내부 프로세스**:
1. **DAG 파일 모니터링** (기본 5초 간격)
   - 새로운 파일 감지
   - 기존 파일 수정 감지
   - 문법 오류 검사

2. **스케줄 평가** (기본 1초 간격)
   - 현재 시간과 스케줄 비교
   - 의존성 확인 (upstream 태스크 완료 여부)
   - 리소스 가용성 확인

3. **태스크 실행**
   - LocalExecutor를 통한 서브프로세스 생성
   - 병렬 실행 (기본 16개 동시 태스크)
   - 상태 업데이트 (RUNNING → SUCCESS/FAILED)

---

## 🔧 4. airflow-init 서비스 (초기 설정)

### 복잡한 초기화 명령
```yaml
command: >
    bash -c "sleep 10 && 
             airflow db init && 
             airflow connections add 'postgres_default' 
             --conn-type 'postgres' 
             --conn-host 'db' 
             --conn-login 'user' 
             --conn-password 'password' 
             --conn-port '5432' 
             --conn-schema 'stockmind'"
```

**실제 실행 순서**:

**Step 1**: `sleep 10`
- 다른 서비스들이 완전히 시작될 시간 확보
- 네트워크 초기화 대기

**Step 2**: `airflow db init`
- 스케줄러와 동일한 DB 초기화 (멱등성)
- 이미 초기화되었으면 스킵

**Step 3**: Connection 생성
- Airflow의 Connection 객체 생성
- DAG에서 `postgres_default`라는 이름으로 DB 연결 가능
- 연결 정보를 Airflow 메타데이터에 암호화하여 저장

### 재시작 정책의 문제점
```yaml
restart: unless-stopped
```
**실제 문제**:
- 초기화는 한 번만 실행되어야 하는데 계속 재시작됨
- 개선안: `restart: no` 또는 `restart: on-failure` 사용 권장

---

## 📊 5. 볼륨과 네트워크 상세

### 볼륨 설정
```yaml
volumes:
    postgres_data:
```
**실제 동작**:
- Docker 볼륨 드라이버가 관리하는 영구 저장소
- 위치: `/var/lib/docker/volumes/postgres_data/_data`
- 파일시스템: 호스트와 동일한 파일시스템 사용
- 권한: Docker 데몬이 관리

### 네트워크 설정
```yaml
networks:
    stockmind-network:
        driver: bridge
```
**실제 동작**:

**Bridge 네트워크 특징**:
- 가상 네트워크 인터페이스 생성 (`docker0`)
- 각 컨테이너에 내부 IP 할당 (172.18.0.0/16 대역)
- NAT를 통한 외부 통신
- 내부 DNS 서버 제공 (컨테이너명으로 통신)

**서비스 간 통신 예시**:
- `db` 컨테이너: `172.18.0.2:5432`
- `airflow-webserver`: `172.18.0.3:8080`
- 내부에서는 `db:5432`로 접근 (DNS 해석)

---

## 🚀 전체 시스템 시작 순서

### Phase 1: 인프라 준비
```
1. Docker 네트워크 생성: stockmind-network
2. Docker 볼륨 생성: postgres_data
3. 필요한 이미지 다운로드 및 빌드
```

### Phase 2: 데이터베이스 시작 (0-30초)
```
1. PostgreSQL 컨테이너 시작
2. 데이터베이스 시스템 초기화
3. 사용자 계정 생성
4. 헬스체크 시작 (5초마다)
5. healthy 상태 도달
```

### Phase 3: Airflow 서비스 시작 (30-60초)
```
1. airflow-init 시작 → DB 스키마 생성
2. airflow-scheduler 시작 → DAG 파싱 시작
3. airflow-webserver 시작 → 웹 인터페이스 활성화
```

### Phase 4: 시스템 준비 완료 (60초 후)
```
1. 웹 인터페이스 접속 가능: http://localhost:8080
2. DAG 실행 가능 상태
3. 로그 및 모니터링 활성화
```

---

## 💾 메모리 및 리소스 사용량

### 예상 리소스 사용량
- **PostgreSQL**: 128-256MB RAM
- **Airflow Webserver**: 512MB-1GB RAM
- **Airflow Scheduler**: 256-512MB RAM
- **Airflow Init**: 256MB RAM (초기화 후 종료)
- **총 필요 메모리**: 약 2GB

### 디스크 사용량
- **Docker 이미지들**: 약 1-2GB
- **PostgreSQL 데이터**: 100MB-1GB (사용량에 따라)
- **로그 파일**: 시간에 따라 증가

---

## 🔍 실제 운영에서의 동작

### 일반적인 워크플로우
1. **개발자가 DAG 작성** → `./dags/` 디렉토리에 저장
2. **스케줄러가 감지** → 새 DAG 파싱 및 등록
3. **스케줄 시간 도달** → 태스크 실행 시작
4. **웹 인터페이스** → 실행 상태 모니터링
5. **로그 확인** → `./logs/` 디렉토리에서 디버깅

### 장애 상황 처리
- **DB 연결 실패**: 자동 재연결 시도
- **스케줄러 크래시**: Docker 자동 재시작
- **웹서버 응답 없음**: 컨테이너 재시작
- **디스크 부족**: 로그 로테이션 필요
