# event-kit

개인과제 4 "이벤트 정합성·재처리"의 제공물입니다. Kafka를 띄우는 compose, 관제 서버를 흉내 내 이벤트를 보내는 발행 도구, 결과를 맞춰 보는 검증 도구, 이벤트 샘플과 기대 결과가 들어 있습니다.

| 파일 | 쓰임 |
| --- | --- |
| `docker-compose.yml` | Kafka(9092) · Kafka UI(8090) · 토픽 5개 |
| `event-publisher.jar` | 샘플을 Kafka로 보내는 `publish`, 서버 결과를 비교하는 `verify` |
| `samples/events-*.jsonl` | 이벤트 샘플 3종 |
| `samples/expected-*.json` | 샘플마다의 기대 결과 |

## Kafka 띄우기

```bash
docker compose up -d
docker compose logs kafka-init      # 마지막에 토픽 5개 목록이 보이면 준비 끝
```

브라우저에서 `http://localhost:8090` → Topics에 아래 5개가 보입니다.

| 토픽 | 파티션 | 쓰임 |
| --- | --- | --- |
| `transport-order-events` | 3 | 운반 오더 이벤트. key = `orderId` |
| `robot-events` | 3 | 로봇 상태 이벤트. key = `serialNumber` |
| `transport-order-events.DLT` · `robot-events.DLT` | 3 | 실패 레코드 |
| `order-closed-events` | 1 | 도전 Lv 9 |

- 여러분 서버와 발행 도구는 `localhost:9092`로 붙습니다.
- 토픽은 위 5개만 씁니다. 자동 생성을 꺼 두었으므로 토픽 이름을 잘못 적으면 새 토픽이 생기지 않고 오류가 납니다.
- MySQL은 들어 있지 않습니다. 여러분 PC의 것을 씁니다.
- `kafka-init` 로그에 `topics with a period ('.') or underscore ('_') could collide` 경고가 두 줄 나옵니다. `.DLT` 토픽 이름 때문에 나오는 안내이고 무시해도 됩니다.
- `kafka-init` 컨테이너는 토픽을 만들고 나면 꺼집니다. 정상입니다.

### 처음부터 다시

샘플을 여러 번 돌리려면 Kafka와 DB를 둘 다 비워야 합니다.

1. 서버 중지
2. `docker compose down -v && docker compose up -d` (토픽과 offset 초기화)
3. DB 테이블 비우기
4. 서버 시작
5. 다시 발행

## 발행 도구

JDK 17 이상이 필요합니다. 여러분 서버가 꺼져 있어도 발행은 됩니다. Kafka에 쌓여 있다가 서버가 켜지면 소비됩니다.

```bash
java -jar event-publisher.jar publish --file samples/events-normal.jsonl
java -jar event-publisher.jar publish --file samples/events-normal.jsonl --key none --rate 0
java -jar event-publisher.jar publish --file samples/events-normal.jsonl --poison
```

| 옵션 | 기본값 | 뜻 |
| --- | --- | --- |
| `--file` | (필수) | 보낼 샘플 파일. 위에서부터 한 줄씩 보냅니다 |
| `--broker` | `localhost:9092` | Kafka 주소 |
| `--rate` | `20` | 초당 건수. `0`이면 쉬지 않고 보냅니다 |
| `--key` | `auto` | `auto`: 오더 이벤트는 `orderId`, 로봇 이벤트는 `serialNumber`를 key로 / `none`: key 없이, 파티션을 차례로 돌아가며 |
| `--poison` | 끔 | 깨진 레코드 3건을 중간에 섞습니다 |

`--poison`이 섞는 3건은 모두 `transport-order-events`로 갑니다. 샘플에 없는 오더 번호를 쓰므로 현황에는 영향이 없습니다.

| key | 무엇이 틀렸나 |
| --- | --- |
| `TO-9001` | 중간에 잘린 JSON |
| `TO-9002` | `version` 없음 |
| `TO-9003` | 모르는 `state`(`TELEPORTED`) |

## 검증 도구

```bash
java -jar event-publisher.jar verify --expected samples/expected-normal.json
java -jar event-publisher.jar verify --expected samples/expected-normal.json --server http://localhost:8080
```

서버의 `GET /api/transport-orders`, `GET /api/robots`, `GET /api/events/stats`를 읽어 기대 결과와 비교하고, 다른 곳을 한 줄에 하나씩 찍습니다.

```
오더 TO-0001 state: 기대 COMPLETED, 실제 IN_PROGRESS
오더 TO-0001 version: 기대 5, 실제 4
로봇 AMR-03 displayState: 기대 IDLE, 실제 EXECUTING
FAIL (3건 다름)
```

| 마지막 줄 | 뜻 |
| --- | --- |
| `OK` | 전부 같음 |
| `OK (stats differ)` | 오더·로봇 현황은 전부 같고 `stats`만 다름 (Lv 5 확인 1이 이 경우) |
| `FAIL (n건 다름)` | 오더나 로봇 현황이 다름 |

비교 규칙은 이렇습니다.

- 오더·로봇은 기대 결과에 있는 필드가 모두 같아야 합니다. `updatedAt`은 보지 않습니다.
- 두 목록 API는 **배열**을 그대로 응답해야 합니다. 페이지 객체로 감싸면 읽지 못합니다.
- `occurredAt`은 같은 순간이면 표기가 달라도 같다고 봅니다(`+09:00` · `Z` · 밀리초 생략). 시간대가 없는 값은 한국 시각으로 읽습니다.
- `stats`는 `applied` · `stale`이 같아야 하고, `duplicates`는 기대값 **이상**이면 통과입니다. 재시작 실험에서는 더 올 수 있기 때문입니다.
- `/api/events/stats`가 404면 `stats`는 건너뜁니다(Lv 1·2 단계).
- 서버가 `stats`에 `conflicts`를 내주면 도전 Lv 7을 한 것으로 보고 기대 결과의 `challenge` 값(`duplicates` 25 · `conflicts` 2)과 비교합니다.

## 이벤트 샘플

한 줄이 이벤트 하나이고(JSON Lines), 파일의 순서가 발행 순서입니다. 오더 12개(PICK 7 · RETURN 2 · CHARGE 2 · MOVE 1)와 로봇 3대의 이야기입니다. 장소와 노드는 제공 지도 `warehouse-map-v1.json`에 실제로 있는 값입니다.

| 파일 | 건수 | 내용 | 기대 `stats` |
| --- | --- | --- | --- |
| `events-normal.jsonl` | 120 | 중복·역순 없음 | applied 120 · stale 0 · duplicates 0 |
| `events-duplicate.jsonl` | 147 | normal + 같은 이벤트 25건이 한 번 더 + 같은 `eventId`에 다른 내용 2건 | applied 120 · stale 0 · duplicates 27 |
| `events-out-of-order.jsonl` | 120 | normal에서 15건을 뒤로 미룸 | applied 105 · stale 15 · duplicates 0 |

- **duplicate**: 중복 25건 가운데 20건은 원본 바로 뒤에 옵니다. 5건은 같은 대상의 더 새로운 이벤트가 지나간 뒤에 옵니다.
- **duplicate**의 "같은 `eventId`에 다른 내용" 2건은 필수 범위에서는 중복으로 세어집니다. 기대 결과는 먼저 온 내용 기준입니다.
- **out-of-order**: 미룬 15건은 모두 같은 대상의 더 높은 `version` 뒤에 놓여 있습니다.

샘플에 나오는 오더는 이렇게 끝납니다.

| 오더 | 종류 | 마지막 상태 | 눈여겨볼 것 |
| --- | --- | --- | --- |
| `TO-0002` | PICK | `COMPLETED` | 중간에 `UNKNOWN`이 됐다가 `IN_PROGRESS`로 돌아옴 |
| `TO-0006` | PICK | `CANCELLED` | `CANCELLING`을 거침 |
| `TO-0007` | PICK | `FAILED` | |
| `TO-0010` | PICK | `UNROUTABLE` | 로봇이 정해지지 않음 |
| `TO-0003` · `TO-0011` | CHARGE | `COMPLETED` | `from`과 `loadUnitId`가 null |
| `TO-0012` | MOVE | `COMPLETED` | `from`과 `loadUnitId`가 null |
| 나머지 5개 | PICK · RETURN | `COMPLETED` | |

## 샘플을 다시 만들기

```bash
python3 tools/make_samples.py           # samples/ 에 다시 만듦
python3 tools/make_samples.py --check   # 만들어 둔 파일이 규칙과 같은지 확인만
```

실행할 때마다 같은 파일이 나옵니다. 만들면서 아래를 스스로 검사합니다.

- 오더 구성과 건수, 오더 상태 10종과 로봇 표시 상태 8종이 모두 나오는지
- normal은 대상마다 `version`이 1부터 하나씩 오르는지
- duplicate는 중복 방지만으로, out-of-order는 `version` 비교만으로 normal과 같은 결과가 되는지
- 방어가 없는 소비자는 duplicate와 out-of-order에서 실제로 틀리는지

지도는 `warehouse-map` 저장소의 `warehouse-map-v1.json` 복사본(`tools/`)을 씁니다.

## 발행 도구를 직접 빌드하기

```bash
cd publisher
gradle jar          # build/libs/event-publisher.jar (Kafka 클라이언트를 함께 묶어 약 10MB)
gradle check        # verify 와 publish 의 순서·key·파티션 시험 19개 (Kafka 없이)
gradle brokerTest   # Kafka 브로커를 PC 안에 띄우고 완성된 jar 로 실제로 보내 보는 시험 5개
```
