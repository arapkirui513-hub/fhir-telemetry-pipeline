"""Initial fixed 3-table clinical telemetry schema.

Revision ID: 0001_initial_schema
Revises:
Create Date: 2026-12-24 07:50:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "0001_initial_schema"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

CLAIM_STATUS_VALUES = (
    "PENDING",
    "PROCESSING",
    "COMPLETED",
    "FAILED_RETRYABLE",
    "DLQ_FAILED",
)


def upgrade() -> None:
    claim_status_enum = sa.Enum(
        *CLAIM_STATUS_VALUES,
        name="claim_status",
        native_enum=True,
    )

    op.create_table(
        "telemetry_claims",
        sa.Column("claim_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("tenant_id", sa.String(length=128), nullable=False),
        sa.Column("idempotency_key", sa.String(length=512), nullable=False),
        sa.Column("object_uri", sa.String(length=1024), nullable=False),
        sa.Column("sha256_checksum", sa.String(length=64), nullable=False),
        sa.Column("resource_type", sa.String(length=64), nullable=False),
        sa.Column("schema_version", sa.String(length=32), nullable=False),
        sa.Column("correlation_id", sa.String(length=128), nullable=False),
        sa.Column("attempt_count", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column(
            "status",
            claim_status_enum,
            server_default=sa.text("'PENDING'"),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("claim_id"),
        sa.UniqueConstraint(
            "tenant_id",
            "idempotency_key",
            name="uq_telemetry_claims_tenant_idempotency_key",
        ),
        sa.CheckConstraint(
            "attempt_count >= 0",
            name="ck_telemetry_claims_attempt_count_non_negative",
        ),
    )
    op.create_index(
        "ix_telemetry_claims_status_updated_at",
        "telemetry_claims",
        ["status", "updated_at"],
        unique=False,
    )
    op.create_index(
        "ix_telemetry_claims_tenant_status_created_at",
        "telemetry_claims",
        ["tenant_id", "status", "created_at"],
        unique=False,
    )
    op.create_index(
        "ix_telemetry_claims_correlation_id",
        "telemetry_claims",
        ["correlation_id"],
        unique=False,
    )

    op.create_table(
        "fhir_observations",
        sa.Column("observation_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("claim_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("tenant_id", sa.String(length=128), nullable=False),
        sa.Column("fhir_resource_id", sa.String(length=128), nullable=False),
        sa.Column("fhir_version_id", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("code_system", sa.String(length=256), nullable=False),
        sa.Column("code", sa.String(length=64), nullable=False),
        sa.Column("display", sa.String(length=256), nullable=True),
        sa.Column("subject_ref", sa.String(length=256), nullable=False),
        sa.Column("device_ref", sa.String(length=256), nullable=False),
        sa.Column("value_quantity", sa.Float(), nullable=False),
        sa.Column("value_unit", sa.String(length=64), nullable=False),
        sa.Column("effective_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "fhir_payload",
            sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql"),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["claim_id"],
            ["telemetry_claims.claim_id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("observation_id"),
        sa.UniqueConstraint(
            "tenant_id",
            "fhir_resource_id",
            "fhir_version_id",
            name="uq_fhir_observations_tenant_resource_version",
        ),
    )
    op.create_index(
        "ix_fhir_observations_claim_id",
        "fhir_observations",
        ["claim_id"],
        unique=False,
    )
    op.create_index(
        "ix_fhir_observations_tenant_subject_effective",
        "fhir_observations",
        ["tenant_id", "subject_ref", "effective_at"],
        unique=False,
    )
    op.create_index(
        "ix_fhir_observations_tenant_code_effective",
        "fhir_observations",
        ["tenant_id", "code", "effective_at"],
        unique=False,
    )

    dlq_status_enum = sa.Enum(
        *CLAIM_STATUS_VALUES,
        name="claim_status",
        native_enum=True,
        create_type=False,
    )
    op.create_table(
        "telemetry_dlq_audit",
        sa.Column("audit_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("claim_id", sa.Uuid(as_uuid=True), nullable=False),
        sa.Column("tenant_id", sa.String(length=128), nullable=False),
        sa.Column("idempotency_key", sa.String(length=512), nullable=False),
        sa.Column("correlation_id", sa.String(length=128), nullable=False),
        sa.Column("failure_stage", sa.String(length=64), nullable=False),
        sa.Column("error_code", sa.String(length=64), nullable=False),
        sa.Column("error_summary", sa.String(length=512), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column(
            "terminal_status",
            dlq_status_enum,
            server_default=sa.text("'DLQ_FAILED'"),
            nullable=False,
        ),
        sa.Column(
            "failed_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["claim_id"],
            ["telemetry_claims.claim_id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("audit_id"),
        sa.CheckConstraint(
            "attempt_count >= 0",
            name="ck_telemetry_dlq_audit_attempt_count_non_negative",
        ),
    )
    op.create_index(
        "ix_telemetry_dlq_audit_claim_failed_at",
        "telemetry_dlq_audit",
        ["claim_id", "failed_at"],
        unique=False,
    )
    op.create_index(
        "ix_telemetry_dlq_audit_tenant_stage_failed_at",
        "telemetry_dlq_audit",
        ["tenant_id", "failure_stage", "failed_at"],
        unique=False,
    )
    op.create_index(
        "ix_telemetry_dlq_audit_correlation_id",
        "telemetry_dlq_audit",
        ["correlation_id"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_telemetry_dlq_audit_correlation_id", table_name="telemetry_dlq_audit")
    op.drop_index("ix_telemetry_dlq_audit_tenant_stage_failed_at", table_name="telemetry_dlq_audit")
    op.drop_index("ix_telemetry_dlq_audit_claim_failed_at", table_name="telemetry_dlq_audit")
    op.drop_table("telemetry_dlq_audit")

    op.drop_index("ix_fhir_observations_tenant_code_effective", table_name="fhir_observations")
    op.drop_index("ix_fhir_observations_tenant_subject_effective", table_name="fhir_observations")
    op.drop_index("ix_fhir_observations_claim_id", table_name="fhir_observations")
    op.drop_table("fhir_observations")

    op.drop_index("ix_telemetry_claims_correlation_id", table_name="telemetry_claims")
    op.drop_index("ix_telemetry_claims_tenant_status_created_at", table_name="telemetry_claims")
    op.drop_index("ix_telemetry_claims_status_updated_at", table_name="telemetry_claims")
    op.drop_table("telemetry_claims")

    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        sa.Enum(*CLAIM_STATUS_VALUES, name="claim_status").drop(bind, checkfirst=True)
