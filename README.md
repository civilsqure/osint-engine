# osint-engine

경량 Go(`go1.22`) 기반의 Redis `Pub/Sub` + `Job Queue` 병렬 배치 워커 및 **무중단 Remote HTTP 플러그인 엔진**입니다.  
작은 AWS 인스턴스(예: 1 GiB RAM)에서도 최소한의 메모리로 많은 동시 워커를 안정적으로 실행하고, 운영 중인 엔진을 중단하지 않은 채 제3자 플러그인을 실시간 등록·교체·삭제할 수 있습니다.

## 아키텍처 개요

1. **Wake-up 트리거 (`Pub/Sub`)**: 배치는 `PUBSUB_CHANNEL`을 구독하며 대기합니다.
2. **순차 큐 소비 (`Job Queue`)**: 트리거 수신 시(및 기동·재연결 직후) `QUEUE_KEY`에서 `LMOVE`로 작업을 순차적으로 꺼내 `PROCESSING_KEY`로 옮긴 뒤 워커 풀에 분배합니다.
3. **무중단 Remote HTTP 플러그인**: HTTP 관리 API(`CONTROL_ADDR`)를 통해 제3자가 개발한 HTTP 엔드포인트를 등록/교체/삭제하며, 메타데이터는 Redis(`PLUGINS_KEY`)에 영속화됩니다.
4. **장애 격리 및 재시도**: 워커별 패닉 복구(`recover`), 작업별 타임아웃(`JOB_TIMEOUT`), 재시도 초과 시 `DLQ_KEY` 이동을 지원합니다.

## 디렉토리 구조

```text
osint-engine/
├── .env.example                    # 공개용 설정 샘플
├── .gitignore                      # 실운영 .env 및 키/바이너리 제외
├── Dockerfile                      # 초경량 멀티스테이지 빌드
├── go.mod
├── cmd/batch/main.go               # 메인 엔진 엔트리포인트
├── examples/sample-http-plugin/    # 제3자 개발자용 샘플 HTTP 플러그인 서버
└── internal/
    ├── config/                     # .env 및 OS 환경변수 로더 (코드 내 기본값 없음)
    ├── control/                    # 무중단 플러그인 관리 HTTP API (Bearer 인증)
    ├── plugin/                     # Remote HTTP 런타임, Redis 저장소, 매니저
    ├── queue/                      # Job JSON 모델
    ├── worker/                     # 고루틴 워커 풀 & 동적 모듈 레지스트리
    ├── modules/                    # 내장 샘플 모듈 (echo, http_fetch)
    └── redis/                      # Pub/Sub 구독 & LMOVE 큐 드레인 루프
```

## 설정 방법

공개 저장소에는 샘플 파일(`.env.example`)만 포함되며, 실운영 `.env` 파일은 `.gitignore`로 제외됩니다.  
모든 설정값은 `.env` 또는 OS 환경변수에 명시해야 합니다(코드 내 하드코딩 기본값 없음).

```bash
cp .env.example .env
```

## 실행 및 테스트

```bash
# 의존성 정리 및 테스트
go mod tidy
go test ./...

# 엔진 빌드 및 실행
go build -o bin/osint-batch ./cmd/batch
./bin/osint-batch
```

---

## 제3자 플러그인 무중단 등록 / 실행 / 삭제 가이드

운영 중인 `osint-engine`을 재시작하지 않고 샘플 플러그인을 붙였다 떼는 전체 과정입니다.

### 1. 샘플 제3자 플러그인 서버 실행 (별도 터미널)

```bash
PLUGIN_ADDR=:9090 go run ./examples/sample-http-plugin
```

### 2. 플러그인 무중단 등록 (`POST /plugins`)

`.env`에 설정한 `ADMIN_TOKEN`으로 인증해 등록합니다. 동일 이름으로 다시 `POST`하면 무중단 버전 교체가 수행됩니다.

```bash
curl -X POST http://localhost:8080/plugins \
  -H "Authorization: Bearer change-me-in-production" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "sample-plugin",
    "kind": "http",
    "version": "1.0.0",
    "endpoint": "http://127.0.0.1:9090/execute",
    "timeout_sec": 10
  }'
```

### 3. 등록된 플러그인 목록 조회 (`GET /plugins`)

```bash
curl http://localhost:8080/plugins \
  -H "Authorization: Bearer change-me-in-production"
```

### 4. Job 실행 테스트 (엔진 재시작 없이 즉시 호출)

```bash
redis-cli RPUSH osint:batch:queue '{"id":"job-1","type":"sample-plugin","payload":{"target":"example.com"}}'
redis-cli PUBLISH osint:batch:wakeup "1"
```

### 5. 플러그인 무중단 삭제 (`DELETE /plugins/{name}`)

```bash
curl -X DELETE http://localhost:8080/plugins/sample-plugin \
  -H "Authorization: Bearer change-me-in-production"
```
