"""Compact, durable signatures for duplicate and conflict detection."""

from src.ingestion import transaction


def ensure_signatures(db, entity):
    if not db.execute(
        f"select 1 from ops.signature_ledger_state where feed = '{entity.feed}'"
    ).fetchone():
        rebuild_signatures(db, entity)


def rebuild_signatures(db, entity):
    """Rebuild one feed from all archived staging, under the publication lock."""
    with transaction(db):
        db.execute(f"delete from ops.event_signatures where feed = '{entity.feed}'")
        archived = db.execute(
            f"""
            select 1 from ops.ingestion_audit
            where feed = '{entity.feed}' and last_success in ('PUBLISHED', 'COMPLETED')
            limit 1
            """
        ).fetchone()
        if archived:
            owner = f"s.{entity.identity}" if entity.identity else "''"
            db.execute(
                f"""
                insert into ops.event_signatures (feed, entity_key, event_ts, record_hash, owner_key)
                select distinct '{entity.feed}', s.{entity.key}, s.event_ts, s.record_hash, {owner}
                from {entity.staging} s join ops.ingestion_audit a on a.file_id = s.file_id
                where s.is_valid and a.last_success in ('PUBLISHED', 'COMPLETED')
                """
            )
        db.execute(f"delete from ops.signature_ledger_state where feed = '{entity.feed}'")
        db.execute(f"insert into ops.signature_ledger_state (feed) values ('{entity.feed}')")


def persist_signatures(db, entity):
    db.execute(
        f"""
        merge into ops.event_signatures t using pending_signatures s
            on t.feed = '{entity.feed}' and t.entity_key = s.entity_key
            and t.event_ts = s.event_ts and t.record_hash = s.record_hash
        when not matched then insert (feed, entity_key, event_ts, record_hash, owner_key)
        values ('{entity.feed}', s.entity_key, s.event_ts, s.record_hash, s.owner_key)
        """
    )
