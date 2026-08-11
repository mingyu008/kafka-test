# 자바 카프카 & 레디스 테스트 환경 (Java Kafka & Redis Test Environment)

이 프로젝트는 **Java 17**, **Spring Boot 3.3.2**, **Kafka (KRaft Mode)**, **Redis**를 사용하여 구축된 테스트 및 학습용 환경입니다. Docker Compose를 통해 로컬에 카프카와 레디스를 1초 만에 띄우고, Spring Boot 애플리케이션으로 두 시스템의 유기적인 연동을 테스트할 수 있습니다.

---

## 🛠️ 기술 스택 (Tech Stack)
* **Java**: OpenJDK 17
* **Framework**: Spring Boot 3.3.2
* **Build Tool**: Maven
* **Message Broker**: Apache Kafka (Confluent CP-Kafka 7.4.0, **KRaft 모드** - 주키퍼 없이 가볍게 실행 가능)
* **NoSQL Database / Cache**: Redis 7.2 (Alpine-based, 초경량)
* **Lombok**: 보일러플레이트 코드 제거 및 로깅을 위함

---

## 📁 프로젝트 구조 (Project Structure)
```text
D:\study\kafka-test
├── docker-compose.yml              # Kafka(KRaft) & Redis 컨테이너 설정 파일
├── pom.xml                         # Maven 빌드 및 의존성 설정 파일
└── src
    ├── main
    │   ├── java
    │   │   └── com
    │   │       └── example
    │   │           └── kafkaredis
    │   │               ├── KafkaRedisApplication.java       # 메인 애플리케이션 클래스
    │   │               ├── controller
    │   │               │   └── TestController.java          # 테스트용 REST API 컨트롤러
    │   │               └── service
    │   │                   ├── KafkaConsumerService.java    # Kafka 컨슈머 (메시지 수신 -> Redis 저장)
    │   │                   ├── KafkaProducerService.java    # Kafka 프로듀서 (메시지 발행)
    │   │                   └── RedisService.java            # Redis CRUD 서비스
    │   └── resources
    │       └── application.yml     # Spring Boot 애플리케이션 설정 파일
    └── test
        └── java
            └── com
                └── example
                    └── kafkaredis
                        └── KafkaRedisApplication.java       # 임베디드 카프카를 이용한 통합 테스트
```

---

## 🚀 빠른 시작 가이드 (Quick Start Guide)

### 1. 인프라 컨테이너 실행 (Docker Compose)
프로젝트 루트 디렉토리(`D:\study\kafka-test`)에서 터미널을 열고 다음 명령어를 실행하여 Redis와 Kafka를 구동합니다.
> **Note**: Windows PowerShell 환경 기준 명령어입니다.

```powershell
# 백그라운드에서 컨테이너 실행
docker compose up -d
```

* 정상적으로 실행되었는지 확인하려면 다음 명령어를 사용하세요:
```powershell
docker compose ps
```

---

### 2. Spring Boot 애플리케이션 실행
인프라 구동이 완료되면 Spring Boot 서버를 시작합니다.

```powershell
# Maven을 이용한 애플리케이션 빌드 및 실행
mvn spring-boot:run
```
또는 IntelliJ IDEA, Eclipse 같은 IDE에서 `KafkaRedisApplication.java` 파일을 열고 **Run** 버튼을 눌러 실행할 수 있습니다. 서버는 기본적으로 **`http://localhost:8080`**에서 실행됩니다.

---

## 🧪 연동 테스트 시나리오 (Integration Test Scenario)

프로젝트에 구현된 API를 호출하여 **Kafka -> Redis 연동 시나리오**를 직접 검증할 수 있습니다.

### 시나리오 개요:
1. 사용자가 API를 통해 Kafka로 메시지를 발행합니다 (`test-topic` 토픽).
2. Spring Boot 내부에 구현된 Kafka Listener(`KafkaConsumerService`)가 이 메시지를 실시간으로 감지하고 수신합니다.
3. 수신한 메시지를 Redis 데이터베이스에 `kafka:last-message`라는 키로 자동 저장합니다.
4. 사용자는 Redis 조회 API를 통해 메시지가 정상적으로 유입되고 저장되었는지 확인합니다.

---

### 💻 테스트 명령어 (PowerShell / curl)

터미널이나 API 테스트 도구(Postman, Talend API Tester 등)를 통해 테스트를 진행해보세요.

#### 1. Redis 단독 테스트 (키-값 쓰기 & 읽기)
* **값 저장 (SET)**
  ```powershell
  Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/redis?key=username&value=charlie"
  ```
  *(출력 결과: `{"status":"success", "key":"username", "value":"charlie"}`)*

* **값 조회 (GET)**
  ```powershell
  Invoke-RestMethod -Method Get -Uri "http://localhost:8080/api/redis?key=username"
  ```
  *(출력 결과: `{"key":"username", "value":"charlie"}`)*

---

#### 2. Kafka -> Redis 연동 통합 테스트 (핵심!)
* **Kafka로 메시지 발행 (PRODUCE)**
  ```powershell
  Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/kafka?message=HelloKafkaAndRedis_2026"
  ```
  *(출력 결과: `{"status":"queued", "topic":"test-topic", "message":"HelloKafkaAndRedis_2026"}`)*
  
  *이때 Spring Boot 로그를 보시면 다음과 같이 실시간으로 주고받는 흐름을 관찰할 수 있습니다:*
  ```text
  [INFO] Sending message to Kafka Topic: 'test-topic' - Message: 'HelloKafkaAndRedis_2026'
  [INFO] Successfully sent message to topic [test-topic] with offset [0]
  [INFO] Received message from Kafka 'test-topic': 'HelloKafkaAndRedis_2026'
  [INFO] Setting value in Redis - Key: kafka:last-message, Value: HelloKafkaAndRedis_2026
  [INFO] Successfully cached Kafka message in Redis under key 'kafka:last-message'
  ```

* **Redis를 통해 마지막으로 수신된 메시지 조회**
  ```powershell
  Invoke-RestMethod -Method Get -Uri "http://localhost:8080/api/kafka/last"
  ```
  *(출력 결과: `{"key":"kafka:last-message", "last_consumed_message":"HelloKafkaAndRedis_2026"}`)*

---

## 🧹 환경 정리 (Clean Up)
테스트를 마친 뒤 Docker 컨테이너 및 리소스를 정리하려면 다음 명령어를 실행합니다.

```powershell
# 컨테이너 정지 및 리소스(볼륨 포함) 삭제
docker compose down -v
```
