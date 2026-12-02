"""LAB 18 Starter Template — Day 18: Data Pipelines (LogiX-VN Zero-Key Edition).

Complete the 7 numbered TODO functions across the 5 Core Milestones:
- Milestone 1 (Core): run_delete_visibility_drill
- Milestone 2 (Core): write_order_and_outbox_atomic, route_outbox_event
- Milestone 3 (Core — Primary Grading Proof): consume_batch_with_sink, run_crash_and_replay_proof
- Milestone 4 (Core): run_slot_hygiene_drill
- Milestone 5 (Core): check_schema_evolution_backward

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from pipeline_engine import (
    CodSinkTable,
    KafkaMessage,
    LocalKafkaBroker,
    LocalSchemaRegistry,
    SimulatedCrashError,
    SourceDatabase,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 15m): Delete Visibility — Batch vs. Log-Based CDC
# =============================================================================
def run_delete_visibility_drill(
    seed_path: Optional[Path] = None,
    delete_shipment_id: str = "LX-DEL-001",
    hop_shipment_id: str = "LX-HOP-001",
) -> Dict[str, Any]:
    """TODO 1: So sánh batch đêm (chỉ thấy trạng thái cuối) với CDC đọc WAL (thấy cả lịch sử)."""
    # 1. Đọc 10 vận đơn ban đầu
    if seed_path is None:
        seed_path = RAW_DATA_DIR / "logix_shipments_seed.json"
    seed_rows = json.loads(Path(seed_path).read_text(encoding="utf-8"))

    # 2. Cắm "thẻ kẹp trang" (replication slot) ở trang 0 TRƯỚC khi ghi gì,
    #    để CDC không bỏ lỡ dòng nhật ký nào.
    db = SourceDatabase()
    db.create_replication_slot("logix_m1_slot", start_lsn=0)

    # 3. Nạp toàn bộ vận đơn
    for row in seed_rows:
        db.insert_shipment(row)

    # 4. Đơn HOP đi qua 3 trạng thái trong ngày
    db.update_shipment_status(hop_shipment_id, "IN_TRANSIT", 1764661000000)
    db.update_shipment_status(hop_shipment_id, "DELIVERY_FAILED", 1764662000000)
    db.update_shipment_status(hop_shipment_id, "COD_COLLECTED", 1764663000000)

    # 5. Xoá cứng đơn DEL
    db.hard_delete_shipment(delete_shipment_id, 1764664000000)

    # 6a. Cách cũ: chụp ảnh nửa đêm (batch) -> chỉ thấy trạng thái cuối
    batch_rows = db.extract_nightly_batch(since_ts_ms=0)
    batch_shipment_ids = [r["shipment_id"] for r in batch_rows]
    batch_saw_delete = delete_shipment_id in batch_shipment_ids
    batch_hop_statuses = [r["status"] for r in batch_rows if r["shipment_id"] == hop_shipment_id]
    batch_saw_intermediate_failed = "DELIVERY_FAILED" in batch_hop_statuses

    # 6b. Cách mới: đọc nhật ký WAL qua CDC -> thấy cả lịch sử, tin xoá và tombstone
    cdc_events = db.read_cdc_events("logix_m1_slot", include_tombstones=True, advance_slot=True)
    cdc_delete_events = [
        e for e in cdc_events
        if e["key"] == delete_shipment_id
        and isinstance(e["value"], dict)  # tombstone có value = None, phải kiểm trước
        and e["value"]["op"] == "d"
    ]
    tombstone_events = [
        e for e in cdc_events
        if e["key"] == delete_shipment_id and e["value"] is None
    ]
    cdc_hop_statuses = [
        e["value"]["after"]["status"]
        for e in cdc_events
        if e["key"] == hop_shipment_id
        and isinstance(e["value"], dict)
        and e["value"]["after"] is not None
    ]

    return {
        "batch_shipment_ids": batch_shipment_ids,
        "batch_saw_delete": batch_saw_delete,
        "batch_saw_intermediate_failed": batch_saw_intermediate_failed,
        "cdc_delete_events": cdc_delete_events,
        "tombstone_events": tombstone_events,
        "cdc_hop_statuses": cdc_hop_statuses,
    }


# =============================================================================
# MILESTONE 2 (Core · 20m): Transactional Outbox & Keyed Routing
# =============================================================================
def write_order_and_outbox_atomic(
    db: SourceDatabase,
    order: Dict[str, Any],
    event_id: str,
    event_type: str = "ShipmentCreated",
    fail_after_order: bool = False,
) -> bool:
    """TODO 2: Ghi đơn + lá thư outbox trong CÙNG một giao dịch: cùng commit hoặc cùng rollback."""
    with db.transaction():
        db.insert_shipment(order)
        if fail_after_order:
            # Giả lập sập giữa hai lần ghi -> db.transaction() tự ROLLBACK cả đơn vừa ghi
            raise RuntimeError("Simulated mid-tx failure")
        db.insert_outbox_event(
            {
                "id": event_id,
                "aggregatetype": "Shipment",
                "aggregateid": order["shipment_id"],
                "type": event_type,
                "payload": order,
            }
        )
    return True


def route_outbox_event(
    broker: LocalKafkaBroker,
    outbox_record: Dict[str, Any],
    topic_prefix: str = "logix",
) -> KafkaMessage:
    """TODO 3: Đóng vai Debezium Outbox Event Router: chọn băng chuyền theo aggregatetype, key = aggregateid."""
    topic = f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
    key = str(outbox_record["aggregateid"])  # cùng mã đơn -> cùng partition -> giữ thứ tự
    payload = outbox_record["payload"]
    if isinstance(payload, str):
        payload = json.loads(payload)
    headers = {"event_id": outbox_record["id"], "event_type": outbox_record["type"]}
    return broker.produce(topic=topic, key=key, value=payload, headers=headers)


# =============================================================================
# MILESTONE 3 (Core · 30m — Primary Grading Proof): Crash-and-Replay Proof
# =============================================================================
def consume_batch_with_sink(
    broker: LocalKafkaBroker,
    topic: str,
    group_id: str,
    sink: CodSinkTable,
    crash_after_n: Optional[int] = None,
) -> int:
    """TODO 4: Consumer at-least-once: ghi vào bảng TRƯỚC, chỉ commit offset SAU khi xong cả lô."""
    messages = broker.poll_ordered_by_lsn(topic, group_id)
    processed = 0
    max_offset_by_partition: Dict[int, int] = {}

    for msg in messages:
        prev = max_offset_by_partition.get(msg.partition, -1)
        max_offset_by_partition[msg.partition] = max(prev, msg.offset)

        if msg.value is None:
            # Bẫy tombstone: tin rỗng, chỉ đếm, không ghi vào bảng
            processed += 1
        else:
            op = msg.value["op"]
            lsn = int(msg.value["lsn"])
            after = msg.value.get("after")
            if sink.mode == "merge":
                if op in ("c", "u", "r"):
                    sink.upsert_shipment(
                        shipment_id=after["shipment_id"],
                        depot_id=after["depot_id"],
                        cod_amount_vnd=int(after["cod_amount_vnd"]),
                        status=after["status"],
                        lsn=lsn,
                    )
                elif op == "d":
                    before = msg.value.get("before") or {}
                    shipment_id = before.get("shipment_id", msg.key)
                    sink.delete_shipment(shipment_id, lsn)
            else:  # append
                if op in ("c", "u", "r"):
                    sink.append_shipment(
                        shipment_id=after["shipment_id"],
                        depot_id=after["depot_id"],
                        cod_amount_vnd=int(after["cod_amount_vnd"]),
                        status=after["status"],
                        lsn=lsn,
                    )
                # op == "d": bảng append không xoá được dòng cũ -> bỏ qua
            processed += 1

        # Tiêm lỗi: sập ngay sau n tin, TRƯỚC khi commit offset
        if crash_after_n is not None and processed == crash_after_n:
            raise SimulatedCrashError(
                f"Consumer crashed after {processed} messages, before committing offsets"
            )

    # Chỉ tới đây (không sập) mới commit offset cho từng partition đã chạm
    for partition, highest_offset in max_offset_by_partition.items():
        broker.commit_offset(topic, group_id, partition, highest_offset + 1)
    return processed


CDC_TOPIC = "logix.public.cod_shipments"


def _load_events_into_broker(events_path: Path) -> LocalKafkaBroker:
    """Hàm phụ: nạp từng dòng tin CDC từ file .jsonl lên một băng chuyền Kafka mới (6 partition)."""
    broker = LocalKafkaBroker()
    broker.create_topic(CDC_TOPIC, num_partitions=6)
    with Path(events_path).open(encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            event = json.loads(line)
            broker.produce(topic=CDC_TOPIC, key=str(event["key"]), value=event["value"])
    return broker


def _run_one_pass(events_path: Path, mode: str, crash_after_n: Optional[int]) -> CodSinkTable:
    """Một lượt đối chứng: băng chuyền mới + bảng mới; nếu sập thì replay từ offset chưa commit."""
    broker = _load_events_into_broker(events_path)
    sink = CodSinkTable(mode=mode)
    group_id = f"cod-settlement-{mode}"
    try:
        consume_batch_with_sink(broker, CDC_TOPIC, group_id, sink, crash_after_n=crash_after_n)
    except SimulatedCrashError:
        # Khởi động lại consumer: đọc lại từ offset cũ (chưa commit) -> replay
        consume_batch_with_sink(broker, CDC_TOPIC, group_id, sink, crash_after_n=None)
    return sink


def run_crash_and_replay_proof(
    events_path: Optional[Path] = None,
    crash_after_n: int = 4,
) -> Dict[str, Any]:
    """TODO 5: Bốn lượt đối chứng: merge/append × không sập/sập rồi replay."""
    if events_path is None:
        events_path = RAW_DATA_DIR / "logix_cod_events.jsonl"

    golden = _run_one_pass(events_path, "merge", None)               # 1. Golden run
    merge = _run_one_pass(events_path, "merge", crash_after_n)       # 2. Merge sập + replay
    append_base = _run_one_pass(events_path, "append", None)         # 3. Append không sập
    append = _run_one_pass(events_path, "append", crash_after_n)     # 4. Append sập + replay

    golden_count = golden.row_count()
    golden_total = golden.total_cod_vnd()
    golden_sha = golden.sha256_checksum()

    merge_count = merge.row_count()
    merge_total = merge.total_cod_vnd()
    merge_sha = merge.sha256_checksum()

    append_count = append.row_count()
    append_total = append.total_cod_vnd()
    append_sha = append.sha256_checksum()

    append_base_count = append_base.row_count()

    return {
        "golden_count": golden_count,
        "golden_total_cod_vnd": golden_total,
        "golden_sha256": golden_sha,
        "merge_count": merge_count,
        "merge_total_cod_vnd": merge_total,
        "merge_sha256": merge_sha,
        "merge_matches_golden": (
            merge_count == golden_count
            and merge_total == golden_total
            and merge_sha == golden_sha
        ),
        "append_count": append_count,
        "append_total_cod_vnd": append_total,
        "append_sha256": append_sha,
        "append_corrupted": (
            append_count != golden_count
            or append_total != golden_total
            or append_sha != golden_sha
        ),
        "append_baseline_count": append_base_count,
        "append_baseline_total_cod_vnd": append_base.total_cod_vnd(),
        "append_baseline_sha256": append_base.sha256_checksum(),
        "replay_extra_rows": append_count - append_base_count,
    }


# =============================================================================
# MILESTONE 4 (Core · 15m): Replication Slot Hygiene Drill
# =============================================================================
def run_slot_hygiene_drill(
    wal_alert_threshold_bytes: int = 32768,
    noise_writes: int = 12,
) -> Dict[str, Any]:
    """TODO 6: Quên rút thẻ kẹp trang -> WAL phình -> báo động -> chữa bằng heartbeat và drop slot."""
    slot = "logix_cod_slot"
    db = SourceDatabase()
    db.create_replication_slot(slot, start_lsn=0)

    # Dừng connector nhưng KHÔNG rút slot, rồi ghi rác vào bảng không được theo dõi
    db.pause_connector(slot)
    db.write_noise_events(count=noise_writes, bytes_each=4096)

    lag_paused = db.get_slot_lag_bytes(slot)
    alert_triggered = lag_paused > wal_alert_threshold_bytes

    # Phục hồi A: bật lại + heartbeat -> thẻ kẹp trang dời tới trang mới nhất
    db.resume_connector(slot)
    db.emit_heartbeat(slot)
    lag_after_hb = db.get_slot_lag_bytes(slot)

    # Phục hồi B: không cần CDC nữa -> rút thẻ + xé trang thừa
    db.drop_replication_slot(slot)
    db.reclaim_wal()
    retained_after_drop = db.total_retained_wal_bytes()

    return {
        "lag_while_paused_bytes": lag_paused,
        "alert_triggered": alert_triggered,
        "lag_after_heartbeat_bytes": lag_after_hb,
        "retained_wal_after_drop_bytes": retained_after_drop,
    }


# =============================================================================
# MILESTONE 5 (Core · 15m): Schema Evolution Compatibility Check (BACKWARD)
# =============================================================================
def check_schema_evolution_backward(
    registry: LocalSchemaRegistry,
    subject: str,
    candidate_schema: Dict[str, Any],
) -> Dict[str, Any]:
    """TODO 7: Kiểm BACKWARD: thêm ô có default thì nhận; ô bắt buộc mới không default hoặc đổi kiểu thì từ chối."""
    prev_schema = registry.get_latest_schema(subject)
    if prev_schema is None:
        ver = registry.register_raw(subject, candidate_schema)
        return {"compatible": True, "registered_version": ver, "breaking_fields": [], "reasons": []}

    prev_fields = {f["name"]: f for f in prev_schema.get("fields", [])}
    breaking_fields: List[str] = []
    reasons: List[str] = []

    for field in candidate_schema.get("fields", []):
        name = field["name"]
        if name not in prev_fields:
            if field.get("required", False) and "default" not in field:
                breaking_fields.append(name)
                reasons.append(
                    f"Trường mới '{name}' bắt buộc nhưng không có default: dữ liệu cũ không có giá trị cho trường này"
                )
        else:
            old_type = prev_fields[name].get("type")
            new_type = field.get("type")
            if new_type != old_type:
                breaking_fields.append(name)
                reasons.append(f"Trường '{name}' đổi kiểu từ {old_type} sang {new_type}")

    if breaking_fields:
        return {
            "compatible": False,
            "registered_version": None,
            "breaking_fields": breaking_fields,
            "reasons": reasons,
        }

    ver = registry.register_raw(subject, candidate_schema)
    return {"compatible": True, "registered_version": ver, "breaking_fields": [], "reasons": []}


def main() -> None:
    """Smoke runner so the starter executes cleanly out of the box (Gate G7)."""
    print("=== LAB 18 Smoke Run (Starter Template) ===")
    m1 = run_delete_visibility_drill()
    print(f"[M1 Delete Visibility]  batch_saw_delete={m1['batch_saw_delete']} | tombstones={len(m1['tombstone_events'])}")

    db = SourceDatabase()
    m2_ok = write_order_and_outbox_atomic(
        db,
        {"shipment_id": "LX-SMOKE-1", "depot_id": "HN-CG", "cod_amount_vnd": 100000, "status": "CREATED"},
        event_id="evt-smoke-1",
    )
    print(f"[M2 Outbox Atomic]      committed={m2_ok}")

    m3 = run_crash_and_replay_proof()
    print(
        f"[M3 Crash & Replay]     merge_matches_golden={m3['merge_matches_golden']} "
        f"| append_corrupted={m3['append_corrupted']}"
    )

    m4 = run_slot_hygiene_drill()
    print(
        f"[M4 Slot Hygiene]       alert_triggered={m4['alert_triggered']} "
        f"| lag_after_hb={m4['lag_after_heartbeat_bytes']}"
    )

    schema_file = RAW_DATA_DIR / "schema_versions.json"
    if schema_file.exists():
        schemas = json.loads(schema_file.read_text(encoding="utf-8"))
        reg = LocalSchemaRegistry(compatibility="BACKWARD")
        r1 = check_schema_evolution_backward(reg, schemas["subject"], schemas["v1_baseline"])
        print(f"[M5 Schema BACKWARD]    v1_compatible={r1['compatible']}")
    print("Starter template ran cleanly without crashing. Now complete TODO 1-7!")


if __name__ == "__main__":
    main()
