"""Tests verifying Alembic initial migration matches the fixed 3-table ORM schema 1-to-1."""

from __future__ import annotations

import io
from pathlib import Path

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config

from fhir_telemetry.models import Base

REPO_ROOT = Path(__file__).resolve().parent.parent


def _alembic_config(database_url: str, *, output_buffer: io.StringIO | None = None) -> Config:
    cfg = Config(str(REPO_ROOT / "alembic.ini"), stdout=output_buffer)
    cfg.set_main_option("script_location", str(REPO_ROOT / "alembic"))
    cfg.set_main_option("sqlalchemy.url", database_url)
    return cfg


class TestAlembicMigrations:
    def test_upgrade_and_downgrade_match_orm_metadata(self, tmp_path: Path) -> None:
        db_file = tmp_path / "migration_check.db"
        sync_url = f"sqlite:///{db_file}"
        cfg = _alembic_config(sync_url)

        engine = sa.create_engine(sync_url)
        try:
            with engine.connect() as conn:
                cfg.attributes["connection"] = conn
                command.upgrade(cfg, "head")

            inspector = sa.inspect(engine)
            created_tables = set(inspector.get_table_names()) - {"alembic_version"}
            expected_tables = set(Base.metadata.tables.keys())
            assert created_tables == expected_tables == {
                "telemetry_claims",
                "fhir_observations",
                "telemetry_dlq_audit",
            }

            # Verify exact column sets and indexes match Base.metadata 1-to-1
            for table_name, orm_table in Base.metadata.tables.items():
                actual_cols = {c["name"] for c in inspector.get_columns(table_name)}
                expected_cols = {c.name for c in orm_table.columns}
                assert actual_cols == expected_cols, f"Column mismatch on {table_name}"

                actual_indexes = {idx["name"] for idx in inspector.get_indexes(table_name)}
                expected_indexes = {idx.name for idx in orm_table.indexes}
                assert expected_indexes.issubset(actual_indexes), f"Missing indexes on {table_name}"

            # Verify unique constraints
            claim_uqs = {
                tuple(uq["column_names"])
                for uq in inspector.get_unique_constraints("telemetry_claims")
            }
            assert ("tenant_id", "idempotency_key") in claim_uqs

            obs_uqs = {
                tuple(uq["column_names"])
                for uq in inspector.get_unique_constraints("fhir_observations")
            }
            assert ("tenant_id", "fhir_resource_id", "fhir_version_id") in obs_uqs

            # Verify foreign keys
            for child_table in ("fhir_observations", "telemetry_dlq_audit"):
                fks = inspector.get_foreign_keys(child_table)
                assert len(fks) == 1
                assert fks[0]["referred_table"] == "telemetry_claims"
                assert fks[0]["constrained_columns"] == ["claim_id"]

            # Clean downgrade removes all 3 tables
            with engine.connect() as conn:
                cfg.attributes["connection"] = conn
                command.downgrade(cfg, "base")

            remaining = set(sa.inspect(engine).get_table_names()) - {"alembic_version"}
            assert remaining == set()
        finally:
            engine.dispose()

    def test_offline_postgresql_sql_generation(
        self,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        cfg = _alembic_config(
            "postgresql+asyncpg://fhir_local:local_only@localhost:5432/fhir_telemetry",
        )
        command.upgrade(cfg, "head", sql=True)
        sql_output = capsys.readouterr().out

        assert "CREATE TYPE claim_status AS ENUM" in sql_output
        assert "CREATE TABLE telemetry_claims" in sql_output
        assert "CREATE TABLE fhir_observations" in sql_output
        assert "CREATE TABLE telemetry_dlq_audit" in sql_output
        assert "JSONB" in sql_output
        assert "uq_telemetry_claims_tenant_idempotency_key" in sql_output
