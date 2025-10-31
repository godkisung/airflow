# 🚀 로컬 데이터 엔지니어링 파이프라인 프로젝트

이 프로젝트는 가상의 데이터를 생성, 처리(ETL), 적재하는 데이터 파이프라인을 로컬 환경(PC)에서 **Docker**를 사용하여 구축합니다.

프로젝트는 두 단계로 구성됩니다.
1.  **Phase 1:** **Apache Airflow**를 사용한 배치(Batch) ETL 파이프라인
2.  **Phase 2:** **Apache Kafka**와 **Apache NiFi**를 사용한 실시간 스트리밍(Streaming) ETL 파이프라인

## 💡 1. 프로젝트 목표

* 데이터 파이프라인의 전체 흐름(E-T-L)을 이해합니다.
* 가짜 데이터(로그, 거래 내역)를 생성하는 Python 스크립트를 작성합니다.
* **원본 데이터와 타겟 DB의 스키마를 다르게 설계**하여 변환(Transform) 작업의 중요성을 학습합니다.
* 배치(Airflow)와 스트리밍(Kafka/NiFi) 아키텍처의 차이점을 경험합니다.
* 모든 인프라를 **Docker**로 직접 구성하고 실행하여 컨테이너 환경에 익숙해집니다.

---

## 🛠️ 2. 기술 스택 (Tech Stack)

### 공통
* **인프라:** Docker / Docker Compose
* **데이터베이스:** PostgreSQL
* **데이터 생성/변환:** Python (Pandas, Faker, SQLAlchemy)

### Phase 1: 배치(Batch)
* **오케스트레이션:** Apache Airflow

### Phase 2: 스트리밍(Streaming)
* **메시지 큐:** Apache Kafka (with Zookeeper)
* **실시간 ETL 툴:** Apache NiFi

---

## 📦 3. 프로젝트 아키텍처

### Phase 1: 배치 (Batch) ETL with Airflow

**매일 1회** 스케줄링되어 작동하는 파이프라인입니다.

1.  **[Airflow DAG]** `PythonOperator`가 `data_generator.py` (Faker)를 실행하여 가짜 로그(JSON)를 로컬 파일로 생성합니다.
2.  **[Airflow DAG]** 두 번째 `PythonOperator`가 `pandas`로 JSON 파일을 읽어옵니다. (Extract)
3.  **[Python]** `pandas`를 사용해 스키마를 변경합니다. (Transform)
    * `ip_address` -> `client_ip`
    * `timestamp` (문자열) -> `log_time` (Timestamp 형식)
    * `status_code` >= 400 -> `is_error` (Boolean) 열 추가
4.  **[Python]** `sqlalchemy`를 사용해 변환된 데이터를 **PostgreSQL**에 적재합니다. (Load)

### Phase 2: 스트리밍 (Streaming) ETL with Kafka & NiFi

데이터가 발생하는 즉시 실시간으로 처리하는 파이프라인입니다.

1.  **[Python Producer]** 별도의 Python 스크립트가 1초마다 가짜 로그를 생성하여 **Kafka**의 `raw_logs` 토픽으로 전송(Produce)합니다.
2.  **[Apache NiFi]** `ConsumeKafka` 프로세서가 `raw_logs` 토픽의 데이터를 실시간으로 구독(Consume)합니다. (Extract)
3.  **[Apache NiFi]** `JoltTransformJSON` 또는 `UpdateAttribute` 프로세서를 사용해 Phase 1과 동일한 로직으로 데이터를 변환합니다. (Transform)
4.  **[Apache NiFi]** `PutSQL` 프로세서가 변환된 데이터를 **PostgreSQL**에 실시간으로 삽입합니다. (Load)

---

## 🗂️ 4. 예상 스키마 (예시: Web Logs)

#### 원본 데이터 (Source: `source_logs.json` 또는 Kafka)

```json
{
  "user_id": "a1b2c3d4-...",
  "ip_address": "192.168.0.10",
  "request_path": "/api/v1/users",
  "status_code": 200,
  "timestamp": "2025-10-29T17:30:05.123Z"
}