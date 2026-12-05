"""Index independently appended SEC handset confirmation audit facts."""

from alembic import op

revision = "0146_sec_handset_receipt"
down_revision = "0145_bark_sec_permits"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE UNIQUE INDEX uq_sec_handset_receipt_outbox
        ON public.audit_events ((payload['approval']->>'outbox_id'))
        WHERE action='notification.sec_handset_confirmation'
    """)
    op.execute("""
        CREATE UNIQUE INDEX uq_sec_handset_receipt_operation
        ON public.audit_events ((payload['approval']->>'operation_id'))
        WHERE action='notification.sec_handset_confirmation'
    """)


def downgrade() -> None:
    op.execute("DROP INDEX public.uq_sec_handset_receipt_operation")
    op.execute("DROP INDEX public.uq_sec_handset_receipt_outbox")
