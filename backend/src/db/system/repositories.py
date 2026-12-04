from __future__ import annotations
import json
from datetime import datetime, timezone
from typing import Optional
from sqlalchemy import delete, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from src.config import Settings
from src.db.helpers.base import utc_now
from src.db.helpers.store import BaseStore
from src.db.system.models import AuthSession, Job, RevokedToken, User, UserIdentity
from src.schema.jobs import JobProgress, JobStatus

class UserRepository(BaseStore[User]):
    def __init__(self, session: AsyncSession) -> None:
        super().__init__(User, session)

    async def find_by_email(self, email: str) -> User | None:
        result = await self.session.execute(select(User).where(User.email == email.strip().lower()))
        return result.scalar_one_or_none()

    async def find_by_provider(self, provider: str, subject: str) -> User | None:
        stmt = (
            select(User)
            .join(UserIdentity, UserIdentity.user_id == User.id)
            .where(UserIdentity.provider == provider, UserIdentity.subject == subject)
        )
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def find_by_google_id(self, google_id: str) -> User | None:
        return await self.find_by_provider("google", google_id)

    async def upsert_oauth_user(
        self, provider: str, subject: str, email: str, name: str,
        avatar_url: str | None = None, access_token_enc: str | None = None,
        refresh_token_enc: str | None = None, token_expires_at: datetime | None = None,
    ) -> tuple[User, UserIdentity]:
        clean_email = email.strip().lower()
        clean_name = name.strip()
        ident_repo = IdentityRepository(self.session)
        identity = await ident_repo.find(provider, subject)
        user: User | None = None
        if identity is not None:
            user = await self.get(identity.user_id)
        if user is None:
            user = await self.find_by_email(clean_email)
        if user is None:
            user = User(email=clean_email, name=clean_name, avatar_url=avatar_url, tier="registered", status="active")
            self.session.add(user)
            await self.session.flush()
        else:
            user.name = clean_name
            if avatar_url:
                user.avatar_url = avatar_url
        if identity is None:
            identity = UserIdentity(
                user_id=user.id, provider=provider, subject=subject,
                access_token_enc=access_token_enc, refresh_token_enc=refresh_token_enc,
                token_expires_at=token_expires_at,
            )
            self.session.add(identity)
        else:
            identity.user_id = user.id
            if access_token_enc is not None:
                identity.access_token_enc = access_token_enc
            if refresh_token_enc is not None:
                identity.refresh_token_enc = refresh_token_enc
            if token_expires_at is not None:
                identity.token_expires_at = token_expires_at
        await self.session.commit()
        await self.session.refresh(user)
        await self.session.refresh(identity)
        return user, identity

    async def upsert_google_user(
        self, google_id: str, email: str, name: str,
        avatar_url: str | None = None, refresh_token: str | None = None,
        access_token: str | None = None, token_expires_at: datetime | None = None,
    ) -> User:
        user, _ = await self.upsert_oauth_user(
            provider="google", subject=google_id, email=email, name=name,
            avatar_url=avatar_url, access_token_enc=access_token,
            refresh_token_enc=refresh_token, token_expires_at=token_expires_at,
        )
        return user

class IdentityRepository(BaseStore[UserIdentity]):
    def __init__(self, session: AsyncSession) -> None:
        super().__init__(UserIdentity, session)

    async def find(self, provider: str, subject: str) -> UserIdentity | None:
        stmt = select(UserIdentity).where(UserIdentity.provider == provider, UserIdentity.subject == subject)
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def find_for_user(self, user_id: str, provider: str) -> UserIdentity | None:
        stmt = select(UserIdentity).where(UserIdentity.user_id == user_id, UserIdentity.provider == provider)
        result = await self.session.execute(stmt)
        return result.scalars().first()

class SessionRepository(BaseStore[AuthSession]):
    def __init__(self, session: AsyncSession) -> None:
        super().__init__(AuthSession, session)

    async def find_active(self, session_id: str) -> AuthSession | None:
        record = await self.session.get(AuthSession, session_id)
        if record is None or record.revoked_at is not None:
            return None
        return record

    async def _revoke_matching(self, field_name: str, value: str) -> None:
        target_col = AuthSession.id if field_name == "id" else AuthSession.user_id
        stmt = update(AuthSession).where(target_col == value, AuthSession.revoked_at.is_(None))
        await self.session.execute(stmt.values(revoked_at=utc_now()))
        await self.session.commit()

    async def revoke(self, session_id: str) -> None:
        await self._revoke_matching("id", session_id)

    async def revoke_all_for_user(self, user_id: str) -> None:
        await self._revoke_matching("user_id", user_id)

    async def rotate(self, record: AuthSession, refresh_hash: str, expires_at: datetime) -> AuthSession:
        record.refresh_hash = refresh_hash
        record.expires_at = expires_at
        record.last_used_at = utc_now()
        await self.session.commit()
        return record

class RevokedTokenRepository(BaseStore[RevokedToken]):
    def __init__(self, session: AsyncSession) -> None:
        super().__init__(RevokedToken, session)

    async def is_revoked(self, jti: str) -> bool:
        if not jti:
            return False
        record = await self.get(jti)
        return record is not None

    async def revoke(self, jti: str, user_id: str, expires_at: datetime) -> RevokedToken:
        existing = await self.get(jti)
        if existing is not None:
            return existing
        return await self.create(jti=jti, user_id=user_id, expires_at=expires_at)

    async def purge_expired(self, cutoff: datetime | None = None) -> int:
        ref_time = cutoff or utc_now()
        result = await self.session.execute(delete(RevokedToken).where(RevokedToken.expires_at < ref_time))
        await self.session.commit()
        return int(result.rowcount or 0)


def _epoch_to_dt(epoch: Optional[float]) -> Optional[datetime]:
    if epoch is None or epoch <= 0.0:
        return None
    return datetime.fromtimestamp(epoch, tz=timezone.utc)


class JobRepository(BaseStore[Job]):
    def __init__(self, session: AsyncSession) -> None:
        super().__init__(Job, session)

    async def get_job(self, job_id: str) -> Optional[Job]:
        stmt = (
            select(Job)
            .where(Job.job_id == job_id)
            .execution_options(populate_existing=True)
        )
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def upsert_state(
        self,
        *,
        job_id: str,
        service_type: str,
        client_ip: str,
        status: str,
        progress: int,
        message: str,
        workload_type: str = "io",
        user_id: Optional[str] = None,
        tier: Optional[str] = None,
        output_path: Optional[str] = None,
        artifact_url: Optional[str] = None,
        error: Optional[str] = None,
        diagnostic_error: Optional[str] = None,
        metadata: Optional[dict] = None,
        generation_id: int = 0,
        tombstone_until: Optional[float] = None,
        created_at: Optional[float] = None,
        started_at: Optional[float] = None,
        completed_at: Optional[float] = None,
    ) -> None:
        now_dt = utc_now()
        meta_str = json.dumps(metadata, ensure_ascii=False) if metadata is not None else None
        created_dt = _epoch_to_dt(created_at) or now_dt
        started_dt = _epoch_to_dt(started_at)
        completed_dt = _epoch_to_dt(completed_at)
        values = {
            "job_id": job_id,
            "user_id": user_id,
            "service_type": service_type,
            "workload_type": workload_type,
            "client_ip": client_ip,
            "tier": tier,
            "status": status,
            "progress": progress,
            "message": message,
            "output_path": output_path,
            "artifact_url": artifact_url,
            "error": error,
            "diagnostic_error": diagnostic_error,
            "metadata_json": meta_str,
            "generation_id": generation_id,
            "tombstone_until": tombstone_until,
            "created_at": created_dt,
            "started_at": started_dt,
            "completed_at": completed_dt,
            "updated_at": now_dt,
        }
        update_cols = {
            "user_id": user_id,
            "tier": tier,
            "status": status,
            "progress": progress,
            "message": message,
            "output_path": output_path,
            "artifact_url": artifact_url,
            "error": error,
            "diagnostic_error": diagnostic_error,
            "metadata_json": meta_str,
            "generation_id": generation_id,
            "tombstone_until": tombstone_until,
            "started_at": started_dt,
            "completed_at": completed_dt,
            "updated_at": now_dt,
        }
        stmt = pg_insert(Job).values(**values).on_conflict_do_update(
            index_elements=[Job.job_id],
            set_=update_cols,
        )
        await self.session.execute(stmt)
        await self.session.commit()

    async def mark_canceled(self, job_id: str, reason: str) -> Optional[Job]:
        row = await self.get_job(job_id)
        if row is None:
            return None
        clean_reason = reason.strip() if reason else "user_requested"
        msg = "Job canceled by user" if clean_reason == "user_requested" else f"Job canceled: {clean_reason}"
        now_dt = utc_now()
        stmt = (
            update(Job)
            .where(Job.job_id == job_id)
            .values(
                status=JobStatus.CANCELED.value,
                message=msg,
                error=msg,
                completed_at=now_dt,
                updated_at=now_dt,
            )
        )
        await self.session.execute(stmt)
        await self.session.commit()
        return await self.get_job(job_id)

    @staticmethod
    def to_progress(row: Job) -> JobProgress:
        parsed_meta: Optional[dict] = None
        if row.metadata_json:
            try:
                raw_meta = json.loads(row.metadata_json)
                if type(raw_meta) is dict:
                    parsed_meta = raw_meta
            except json.JSONDecodeError:
                parsed_meta = None
        try:
            st = JobStatus(row.status)
        except ValueError:
            st = JobStatus.FAILED
        tpl = Settings.JOB_ARTIFACT_URL_TEMPLATE
        artifact_url = row.artifact_url or (
            tpl.format(job_id=row.job_id) if (st == JobStatus.COMPLETE and tpl) else None
        )
        return JobProgress(
            job_id=row.job_id,
            status=st,
            progress=row.progress,
            message=row.message,
            user_id=row.user_id,
            artifact_url=artifact_url,
            error=row.error,
            metadata=parsed_meta,
            tombstone_until=row.tombstone_until,
            generation_id=row.generation_id,
        )
