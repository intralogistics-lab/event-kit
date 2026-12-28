#!/usr/bin/env python3
"""이벤트 샘플 3종과 기대 결과 3종을 만든다.

    python3 tools/make_samples.py          # samples/ 에 다시 만든다
    python3 tools/make_samples.py --check  # 만들어 둔 파일이 지금 규칙과 같은지 확인만 한다

실행할 때마다 같은 파일이 나온다(난수 시드와 이벤트 ID 가 고정).
지도는 warehouse-map 저장소의 warehouse-map-v1.json 복사본을 쓴다.
"""
import json
import random
import sys
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "samples"
KST = timezone(timedelta(hours=9))
BASE = datetime(2027, 4, 29, 10, 0, 0, tzinfo=KST)
NAMESPACE = uuid.UUID("5b0f6c1e-7a52-4a0b-9d3e-000000000004")
SPEED = 2.0  # 노드/초

DUP_NEAR, DUP_LATE, CONFLICTS, MOVED = 20, 5, 2, 15

# ---------------------------------------------------------------- 지도

_map = json.loads((ROOT / "tools" / "warehouse-map-v1.json").read_text(encoding="utf-8"))
NODE_OF = {l["code"]: l["nodeId"] for l in _map["locations"]}
_next = {}
for e in _map["edges"]:
    _next.setdefault(e["startNodeId"], []).append(e["endNodeId"])


def path(a, b):
    """엣지 방향을 따른 최단 경로(노드 목록, 양 끝 포함)."""
    prev, queue = {a: None}, deque([a])
    while queue:
        n = queue.popleft()
        if n == b:
            out = []
            while n is not None:
                out.append(n)
                n = prev[n]
            return out[::-1]
        for m in _next.get(n, []):
            if m not in prev:
                prev[m] = n
                queue.append(m)
    raise SystemExit(f"경로 없음: {a} -> {b}")


# ---------------------------------------------------------------- 이벤트 만들기

events = []  # (시각, 만든 순서, 본문)


def iso(t):
    return (BASE + timedelta(seconds=round(t, 3))).isoformat(timespec="milliseconds")


class Order:
    def __init__(self, oid, typ, frm, to, load):
        self.id, self.type, self.frm, self.to, self.load = oid, typ, frm, to, load
        self.version = 0

    def emit(self, t, state, robot):
        self.version += 1
        events.append((t, len(events), {
            "eventId": str(uuid.uuid5(NAMESPACE, f"{self.id}/{self.version}")),
            "eventType": "TRANSPORT_ORDER_CHANGED",
            "occurredAt": iso(t),
            "orderId": self.id,
            "version": self.version,
            "type": self.type,
            "state": state,
            "robot": robot,
            "from": self.frm,
            "to": self.to,
            "loadUnitId": self.load,
        }))


class Robot:
    def __init__(self, serial, park, soc):
        self.serial, self.node, self.soc = serial, NODE_OF[park], soc
        self.version, self.t = 0, 0.0

    def emit(self, t, state, order_id, node="same"):
        self.version += 1
        if node != "same":
            self.node = node
        events.append((t, len(events), {
            "eventId": str(uuid.uuid5(NAMESPACE, f"{self.serial}/{self.version}")),
            "eventType": "ROBOT_STATE_CHANGED",
            "occurredAt": iso(t),
            "serialNumber": self.serial,
            "version": self.version,
            "displayState": state,
            "stateOfCharge": self.soc,
            "lastNodeId": self.node,
            "currentOrderId": order_id,
        }))

    def drive(self, t, nodes, order_id, stops=1):
        """nodes 를 따라간다. 중간에 stops 번, 그리고 도착했을 때 상태를 알린다. 도착 시각을 돌려준다."""
        if len(nodes) < 2:
            return t
        marks = sorted({round(len(nodes) * (i + 1) / (stops + 1)) for i in range(stops)} - {0, len(nodes) - 1})
        for i in marks + [len(nodes) - 1]:
            self.soc = max(1, self.soc - 1)
            self.emit(t + i / SPEED, "EXECUTING", order_id, nodes[i])
        return t + (len(nodes) - 1) / SPEED


def run(robot, order, variant="normal"):
    """로봇 한 대가 오더 하나를 처음부터 끝까지 수행하며 이벤트를 낸다."""
    t = robot.t
    order.emit(t, "CREATED", None)
    order.emit(t + 0.2, "RELEASED", None)
    order.emit(t + 1.0, "ASSIGNED", robot.serial)
    robot.emit(t + 1.1, "EXECUTING", order.id)
    order.emit(t + 2.0, "IN_PROGRESS", robot.serial)
    t += 2.0
    to_node = NODE_OF[order.to]
    legs = [path(robot.node, NODE_OF[order.frm]), path(NODE_OF[order.frm], to_node)] if order.frm \
        else [path(robot.node, to_node)]

    if variant == "cancelled":            # 상자를 집으러 가는 길에 취소
        half = legs[0][: max(2, len(legs[0]) // 2)]
        t = robot.drive(t, half, order.id, stops=0)
        order.emit(t + 0.3, "CANCELLING", robot.serial)
        order.emit(t + 1.8, "CANCELLED", robot.serial)
        robot.emit(t + 1.9, "IDLE", None)
        robot.t = t + 5
        return

    if len(legs) == 2:
        t = robot.drive(t, legs[0], order.id, stops=0) + 2  # 집는 데 2초
    last = legs[-1]
    mid = len(last) // 2

    if variant == "failed":               # 가던 중 오류
        t = robot.drive(t, last[: mid + 1], order.id, stops=0)
        robot.emit(t + 0.2, "ERROR", order.id)
        order.emit(t + 0.5, "FAILED", robot.serial)
        robot.emit(t + 20, "IDLE", None)
        robot.t = t + 23
        return

    if variant in ("unknown", "paused"):  # 가던 중 끊기거나 멈췄다가 이어 감
        t = robot.drive(t, last[: mid + 1], order.id, stops=0)
        if variant == "unknown":
            robot.emit(t + 0.5, "OFFLINE", order.id)
            order.emit(t + 3.6, "UNKNOWN", robot.serial)
            robot.emit(t + 8.0, "EXECUTING", order.id)
            order.emit(t + 8.3, "IN_PROGRESS", robot.serial)
            t += 8.5
        else:
            robot.emit(t + 0.5, "PAUSED", order.id)
            robot.emit(t + 6.5, "EXECUTING", order.id)
            t += 6.6
        t = robot.drive(t, last[mid:], order.id, stops=0)
    else:
        t = robot.drive(t, last, order.id, stops=1)

    if order.frm:
        t += 2                            # 내려놓는 데 2초
    order.emit(t, "COMPLETED", robot.serial)
    if order.type == "CHARGE":
        robot.emit(t + 0.1, "CHARGING", None)
        robot.soc = min(100, robot.soc + 6)
        robot.emit(t + 30, "CHARGING", None)
        robot.t = t + 33
    else:
        robot.emit(t + 0.1, "IDLE", None)
        robot.t = t + 3


def build_normal():
    events.clear()
    r1, r2, r3 = Robot("AMR-01", "PP-01", 96), Robot("AMR-02", "PP-02", 88), Robot("AMR-03", "PP-03", 41)
    r1.emit(0.0, "IDLE", None)
    r2.emit(0.1, "IDLE", None)
    node, r3.node = r3.node, None
    r3.emit(0.2, "POSITION_UNKNOWN", None)        # 아직 위치를 모름
    r3.emit(2.0, "IDLE", None, node)
    r1.t, r2.t, r3.t = 4.0, 6.0, 9.0

    run(r1, Order("TO-0001", "PICK", "A-01-05", "ST-01", "TOTE-0001"))
    run(r2, Order("TO-0002", "PICK", "B-05-12", "ST-03", "TOTE-0002"), "unknown")
    run(r3, Order("TO-0003", "CHARGE", None, "CH-01", None))
    run(r1, Order("TO-0004", "RETURN", "ST-01", "A-01-05", "TOTE-0001"))
    run(r2, Order("TO-0005", "PICK", "A-03-10", "ST-02", "TOTE-0003"), "paused")
    run(r3, Order("TO-0006", "PICK", "C-09-07", "ST-04", "TOTE-0004"), "cancelled")
    run(r1, Order("TO-0007", "PICK", "A-02-08", "ST-01", "TOTE-0005"), "failed")
    run(r2, Order("TO-0008", "RETURN", "ST-03", "B-05-12", "TOTE-0002"))
    run(r3, Order("TO-0009", "PICK", "B-06-03", "ST-03", "TOTE-0006"))

    blocked = Order("TO-0010", "PICK", "C-10-21", "ST-05", "TOTE-0007")   # 경로가 없어 내보내지 못한 오더
    blocked.emit(r3.t - 20, "CREATED", None)
    blocked.emit(r3.t - 19.7, "UNROUTABLE", None)

    run(r2, Order("TO-0011", "CHARGE", None, "CH-02", None))
    run(r3, Order("TO-0012", "MOVE", None, "PP-03", None))
    r1.emit(r1.t + 5, "UNAVAILABLE", None)        # 오류가 났던 로봇을 운영자가 배정에서 뺌

    return [body for _, _, body in sorted(events, key=lambda e: (e[0], e[1]))]


# ---------------------------------------------------------------- 중복 · 역순 섞기

def key_of(e):
    return e.get("orderId") or e.get("serialNumber")


def index_of(lst, key, version):
    return next(i for i, e in enumerate(lst) if key_of(e) == key and e["version"] == version)


def last_version(lst):
    out = {}
    for e in lst:
        out[key_of(e)] = max(out.get(key_of(e), 0), e["version"])
    return out


def build_duplicate(normal):
    rng = random.Random(404)
    last = last_version(normal)
    out = list(normal)

    # 늦게 오는 중복: 같은 대상의 더 새로운 이벤트 2~3건 뒤. 앞의 둘은 그 대상의 마지막 이벤트 뒤에 둔다.
    late = [("TO-0001", last["TO-0001"] - 1, last["TO-0001"]),
            ("AMR-03", last["AMR-03"] - 1, last["AMR-03"]),
            ("TO-0005", 2, 4), ("TO-0009", 3, 5), ("AMR-02", 6, 8)]
    assert len(late) == DUP_LATE
    for key, version, after in late:
        dup = dict(out[index_of(out, key, version)])
        out.insert(min(len(out), index_of(out, key, after) + rng.choice((2, 3)) + 1), dup)

    # 같은 eventId 에 다른 내용 (도전 Lv 7). 먼저 온 쪽이 원본이다.
    changed = [("TO-0008", 4, {"to": "B-05-14"}), ("AMR-01", 9, {"stateOfCharge": 12})]
    assert len(changed) == CONFLICTS
    for key, version, patch in changed:
        i = index_of(out, key, version)
        out.insert(min(len(out), i + 3), {**out[i], **patch})

    # 바로 뒤따라오는 중복
    taken = {(k, v) for k, v, _ in late} | {(k, v) for k, v, _ in changed}
    pool = [(key_of(e), e["version"]) for e in normal if (key_of(e), e["version"]) not in taken]
    for key, version in rng.sample(pool, DUP_NEAR):
        i = index_of(out, key, version)
        out.insert(i + 1, dict(out[i]))
    return out


def build_out_of_order(normal):
    rng = random.Random(1505)
    last = last_version(normal)
    # (대상, 미루는 version, 이 version 뒤로). 앞의 여섯은 그 대상의 마지막 이벤트 뒤로 간다.
    moves = [("TO-0001", 4, last["TO-0001"]), ("TO-0004", 3, last["TO-0004"]), ("TO-0009", 4, last["TO-0009"]),
             ("TO-0012", 3, last["TO-0012"]), ("AMR-02", last["AMR-02"] - 2, last["AMR-02"]),
             ("AMR-03", last["AMR-03"] - 1, last["AMR-03"]),
             ("TO-0002", 3, 5), ("TO-0003", 2, 3), ("TO-0005", 4, 5), ("TO-0006", 3, 5), ("TO-0007", 2, 4),
             ("TO-0008", 1, 3), ("TO-0011", 3, 4), ("AMR-01", 5, 7), ("AMR-01", 12, 14)]
    assert len(moves) == MOVED
    out = list(normal)
    for key, version, after in moves:
        event = out.pop(index_of(out, key, version))
        out.insert(min(len(out), index_of(out, key, after) + rng.choice((1, 2, 3))), event)
    return out


# ---------------------------------------------------------------- 기준 소비자 (기대 결과 계산)

def consume(lines, dedupe=True, versioned=True):
    """과제의 필수 규칙대로 처리한 결과. dedupe·versioned 를 끄면 방어가 없는 소비자가 된다."""
    state, seen = {}, {}
    stats = {"applied": 0, "stale": 0, "duplicates": 0, "conflicts": 0}
    for e in lines:
        if dedupe and e["eventId"] in seen:
            stats["duplicates"] += 1
            if seen[e["eventId"]] != e:
                stats["conflicts"] += 1
            continue
        seen[e["eventId"]] = e
        current = state.get(key_of(e))
        if versioned and current and e["version"] <= current["version"]:
            stats["stale"] += 1
            continue
        state[key_of(e)] = e
        stats["applied"] += 1
    return state, stats


def view(e):
    out = {k: v for k, v in e.items() if k not in ("eventId", "eventType")}
    order = ["orderId", "type", "state", "version", "robot", "from", "to", "loadUnitId", "occurredAt"] \
        if "orderId" in e else \
        ["serialNumber", "displayState", "stateOfCharge", "lastNodeId", "currentOrderId", "version", "occurredAt"]
    return {k: out[k] for k in order}


def expected(lines):
    state, stats = consume(lines)
    orders = [view(e) for k, e in sorted(state.items()) if k.startswith("TO-")]
    robots = [view(e) for k, e in sorted(state.items()) if k.startswith("AMR-")]
    return {
        "transportOrders": orders,
        "robots": robots,
        "stats": {"applied": stats["applied"], "stale": stats["stale"], "duplicates": stats["duplicates"]},
        "challenge": {"stats": {"duplicates": stats["duplicates"] - stats["conflicts"], "conflicts": stats["conflicts"]}},
    }


# ---------------------------------------------------------------- 점검

def check(normal, dup, ooo):
    def same_final(a, b):
        return consume(a)[0] == consume(b)[0]

    problems = []

    def need(ok, what):
        if not ok:
            problems.append(what)

    types = {}
    for e in normal:
        if "orderId" in e and e["version"] == 1:
            types[e["type"]] = types.get(e["type"], 0) + 1
    need(types == {"PICK": 7, "RETURN": 2, "CHARGE": 2, "MOVE": 1}, f"오더 구성 {types}")
    need(len({e["serialNumber"] for e in normal if "serialNumber" in e}) == 3, "로봇 3대")
    need(len({e["eventId"] for e in normal}) == len(normal), "normal 의 eventId 가 겹침")

    seen = {}
    for e in normal:                      # normal: 대상마다 version 이 1 부터 하나씩, 시각도 뒤로만
        k = key_of(e)
        need(e["version"] == seen.get(k, (0, ""))[0] + 1, f"normal {k} version {e['version']}")
        need(e["occurredAt"] > seen.get(k, (0, ""))[1], f"normal {k} 시각")
        seen[k] = (e["version"], e["occurredAt"])
    need({e["state"] for e in normal if "state" in e} ==
         {"CREATED", "RELEASED", "ASSIGNED", "IN_PROGRESS", "COMPLETED", "FAILED", "CANCELLING", "CANCELLED",
          "UNROUTABLE", "UNKNOWN"}, "오더 상태 10종이 모두 나와야 함")
    need({e["displayState"] for e in normal if "displayState" in e} ==
         {"OFFLINE", "ERROR", "POSITION_UNKNOWN", "UNAVAILABLE", "PAUSED", "CHARGING", "EXECUTING", "IDLE"},
         "표시 상태 8종이 모두 나와야 함")
    nodes = {n["nodeId"] for n in _map["nodes"]}
    need(all(e["lastNodeId"] in nodes or e["lastNodeId"] is None for e in normal if "serialNumber" in e),
         "지도에 없는 노드")

    _, s = consume(normal)
    need(s == {"applied": len(normal), "stale": 0, "duplicates": 0, "conflicts": 0}, f"normal stats {s}")

    _, s = consume(dup)
    need(len(dup) == len(normal) + DUP_NEAR + DUP_LATE + CONFLICTS, "duplicate 건수")
    need(s == {"applied": len(normal), "stale": 0, "duplicates": DUP_NEAR + DUP_LATE + CONFLICTS,
               "conflicts": CONFLICTS}, f"duplicate stats {s}")
    need(same_final(dup, normal), "duplicate 의 최종 상태가 normal 과 달라짐")
    need(consume(dup, versioned=False)[0] == consume(normal)[0], "중복 방지만으로 duplicate 가 맞아야 함 (Lv 3)")
    naive = consume(dup, dedupe=False, versioned=False)[0]
    wrong = [k for k in naive if naive[k] != consume(normal)[0][k]]
    need(any(k.startswith("TO-") for k in wrong), "방어 없는 소비자가 duplicate 에서 틀리는 오더가 있어야 함")

    _, s = consume(ooo)
    need(sorted(e["eventId"] for e in ooo) == sorted(e["eventId"] for e in normal), "out-of-order 는 순서만 달라야 함")
    need(s == {"applied": len(normal) - MOVED, "stale": MOVED, "duplicates": 0, "conflicts": 0},
         f"out-of-order stats {s}")
    need(same_final(ooo, normal), "out-of-order 의 최종 상태가 normal 과 달라짐")
    naive = consume(ooo, versioned=False)[0]
    wrong = sorted(k for k in naive if naive[k] != consume(normal)[0][k])
    need(sum(k.startswith("TO-") for k in wrong) >= 3 and any(k.startswith("AMR-") for k in wrong),
         f"version 비교 없는 소비자가 틀리는 대상: {wrong}")
    return problems


def render(normal, dup, ooo):
    def jsonl(lines):
        return "".join(json.dumps(e, ensure_ascii=False, separators=(",", ":")) + "\n" for e in lines)

    def pretty(obj):
        return json.dumps(obj, ensure_ascii=False, indent=2) + "\n"

    return {
        "events-normal.jsonl": jsonl(normal),
        "events-duplicate.jsonl": jsonl(dup),
        "events-out-of-order.jsonl": jsonl(ooo),
        "expected-normal.json": pretty(expected(normal)),
        "expected-duplicate.json": pretty(expected(dup)),
        "expected-out-of-order.json": pretty(expected(ooo)),
    }


def main():
    normal = build_normal()
    dup, ooo = build_duplicate(normal), build_out_of_order(normal)
    problems = check(normal, dup, ooo)
    if problems:
        raise SystemExit("규칙에 어긋남:\n  " + "\n  ".join(problems))
    files = render(normal, dup, ooo)
    if "--check" in sys.argv:
        stale = [n for n, text in files.items() if not (OUT / n).exists() or (OUT / n).read_text(encoding="utf-8") != text]
        if stale:
            raise SystemExit("다시 만들어야 하는 파일: " + ", ".join(stale))
        print("모두 통과")
        return
    OUT.mkdir(exist_ok=True)
    for name, text in files.items():
        (OUT / name).write_text(text, encoding="utf-8")
    orders = sum("orderId" in e for e in normal)
    print(f"normal {len(normal)}건 (오더 {orders} · 로봇 {len(normal) - orders}) / duplicate {len(dup)}건 / "
          f"out-of-order {len(ooo)}건")
    for name in ("normal", "duplicate", "out-of-order"):
        e = json.loads(files[f"expected-{name}.json"])
        print(f"  expected-{name}: stats {e['stats']}  도전 {e['challenge']['stats']}")


if __name__ == "__main__":
    main()
