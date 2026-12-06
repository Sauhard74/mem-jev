LET $revoked = SELECT tenant_id, details.procedure_version_id AS version, count() AS total FROM audit_event WHERE event_type = "outcome_credit_revoked" AND details.procedure_version_id != NONE AND details.procedure_version_id != "" AND details.prior_credit_class IN ["causal_success", "causal_failure"] GROUP BY tenant_id, version;
FOR $row IN $revoked {
    IF array::len(SELECT VALUE id FROM tenant_erasure_fence WHERE tenant_id = $row.tenant_id LIMIT 1) = 0 {
        UPDATE procedure_version SET revoked_credit_count = $row.total WHERE tenant_id = $row.tenant_id AND procedure_version_id = $row.version AND revoked_credit_count = NONE;
    };
};
