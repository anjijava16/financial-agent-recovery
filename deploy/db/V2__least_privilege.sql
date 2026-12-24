-- The database, not only the code, decides who may write effects: the gateway role and nobody else.
-- The roles are created by deploy/db/roles.sh before migration.
GRANT USAGE ON SCHEMA public TO intake, gateway, reconciler, analyst;

GRANT SELECT, INSERT ON source_journal TO intake;
GRANT SELECT, INSERT, UPDATE ON stream_head TO intake;
GRANT SELECT, INSERT ON stream_ownership TO intake;
GRANT INSERT ON epoch_history TO intake;
GRANT SELECT ON active_policy TO intake;
GRANT SELECT, INSERT, UPDATE, DELETE ON intake_outbox TO intake;

GRANT SELECT ON source_journal, active_policy, reassessment TO gateway;
GRANT UPDATE (singleton) ON active_policy TO gateway; -- PostgreSQL requires this for SELECT ... FOR SHARE
GRANT SELECT, UPDATE (epoch, owner, lease_until) ON stream_ownership TO gateway;
GRANT INSERT ON epoch_history TO gateway;
GRANT SELECT, INSERT, UPDATE ON proposal_inbox, stream_checkpoint TO gateway;
GRANT SELECT, INSERT ON review_inbox, evidence_rejection, effect_ledger, effect_evidence TO gateway;
GRANT SELECT, INSERT, UPDATE, DELETE ON gateway_outbox TO gateway;

GRANT SELECT ON ALL TABLES IN SCHEMA public TO reconciler;
GRANT UPDATE (halted) ON stream_ownership TO reconciler;
GRANT UPDATE (superseded_by) ON effect_ledger TO reconciler;
GRANT UPDATE ON active_policy TO reconciler;
GRANT INSERT ON policy_history, repair_request, reassessment TO reconciler;
GRANT INSERT, UPDATE ON recovery_exception TO reconciler;
GRANT INSERT, UPDATE, DELETE ON recovery_outbox TO reconciler;

-- The MCP server reads evidence for the exception analyst and can change nothing.
GRANT SELECT ON source_journal, effect_ledger, effect_evidence, review_inbox, evidence_rejection, proposal_inbox,
    recovery_exception, repair_request TO analyst;
