from collections import Counter, defaultdict
from datetime import datetime, date
from pathlib import Path
import sys

from google.cloud.firestore_v1.base_query import FieldFilter

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.config import get_config, get_firestore_config, get_pipeline_config
from src.services.firestore_service import FirestoreService


def parse_target_date(value: str | None) -> date:
    if value:
        for fmt in ("%d%m%Y", "%Y%m%d", "%Y-%m-%d"):
            try:
                return datetime.strptime(value, fmt).date()
            except ValueError:
                pass
    return datetime.now().astimezone().date()


def main():
    service = FirestoreService()
    if not service.connect():
        print("connect False")
        return

    config = get_config()
    firestore_config = get_firestore_config()
    pipeline_config = get_pipeline_config()
    agent_ids = [a.strip() for a in config.agent_id.split(",") if a.strip()]
    target_date = parse_target_date(getattr(pipeline_config, "target_date", None))
    target_timezone = getattr(pipeline_config, "target_timezone", "America/Santiago")
    start_ts, end_ts = service._target_date_epoch_range(target_date, target_timezone)

    audio_docs = service.client.collection(firestore_config.audios_status_collection).stream()

    audio_total = 0
    audio_in_date = 0
    audio_by_status = Counter()
    audio_by_agent = Counter()
    audio_by_agent_status = defaultdict(Counter)
    audio_date_by_agent_status = defaultdict(Counter)
    audio_missing_ts = 0
    audio_samples = defaultdict(list)
    audio_conversations_in_date = set()

    for doc in audio_docs:
        audio_total += 1
        data = doc.to_dict()
        agent = data.get("agent_id") or "<missing>"
        status = data.get("status") or "<missing>"
        audio_by_status[status] += 1
        audio_by_agent[agent] += 1
        audio_by_agent_status[agent][status] += 1

        ts = data.get("time_stamp")
        in_date = False
        if ts is None:
            audio_missing_ts += 1
        else:
            try:
                in_date = start_ts <= int(ts) < end_ts
            except Exception:
                audio_missing_ts += 1

        if in_date:
            audio_in_date += 1
            audio_date_by_agent_status[agent][status] += 1
            conv = data.get("conversation_id") or data.get("id_conversacion")
            if conv:
                audio_conversations_in_date.add(conv)
            if len(audio_samples[agent]) < 10:
                audio_samples[agent].append(
                    {
                        "doc": doc.id,
                        "conversation_id": conv,
                        "agent_id": agent,
                        "status": status,
                        "time_stamp": ts,
                        "file_name": data.get("file_name") or data.get("filename"),
                    }
                )

    # Conversation records for same local date by processed_at.
    tz_start_dt = datetime.fromtimestamp(start_ts).astimezone()
    tz_end_dt = datetime.fromtimestamp(end_ts).astimezone()
    # Use existing helper from writing-audios only for audio epoch; registros_llamadas has ISO processed_at.
    # Query all today's registros by processed_at string using Chile date converted through timestamps.
    from zoneinfo import ZoneInfo
    tz = ZoneInfo(target_timezone)
    start_local = datetime.combine(target_date, datetime.min.time(), tzinfo=tz)
    end_local = datetime.combine(target_date, datetime.max.time(), tzinfo=tz)
    start_iso = start_local.astimezone(ZoneInfo("UTC")).isoformat()
    end_iso = end_local.astimezone(ZoneInfo("UTC")).isoformat()

    call_docs = (
        service.client.collection(firestore_config.registros_llamadas_collection)
        .where(filter=FieldFilter("processed_at", ">=", start_iso))
        .where(filter=FieldFilter("processed_at", "<", end_iso))
        .stream()
    )

    calls_by_agent = Counter()
    calls_total = 0
    calls_with_audio_status = 0
    for doc in call_docs:
        calls_total += 1
        data = doc.to_dict()
        agent = data.get("agent_id") or "<missing>"
        calls_by_agent[agent] += 1
        conv = data.get("conversation_id") or doc.id
        if conv in audio_conversations_in_date:
            calls_with_audio_status += 1

    print(f"target_date {target_date.isoformat()}")
    print(f"target_timezone {target_timezone}")
    print(f"configured_agent_ids {agent_ids}")
    print(f"audio_status_collection {firestore_config.audios_status_collection}")
    print(f"registros_llamadas_collection {firestore_config.registros_llamadas_collection}")
    print(f"audio_total_all_dates {audio_total}")
    print(f"audio_total_target_date {audio_in_date}")
    print(f"audio_missing_or_bad_time_stamp {audio_missing_ts}")
    print(f"audio_by_status_all_dates {dict(audio_by_status)}")
    print(f"audio_by_agent_all_dates {dict(audio_by_agent)}")
    print("audio_by_agent_status_all_dates")
    for agent, counter in audio_by_agent_status.items():
        print(agent, dict(counter))
    print("audio_by_agent_status_target_date")
    for agent, counter in audio_date_by_agent_status.items():
        print(agent, dict(counter))
    print(f"calls_total_target_date {calls_total}")
    print(f"calls_by_agent_target_date {dict(calls_by_agent)}")
    print(f"calls_with_audio_status_same_date {calls_with_audio_status}")
    print("audio_samples_target_date")
    for agent, samples in audio_samples.items():
        print(agent, samples)


if __name__ == "__main__":
    main()
