DEFINE FIELD IF NOT EXISTS trust_fence ON TABLE trace_run TYPE option<int>;
DEFINE INDEX IF NOT EXISTS outcome_credit_version_class ON TABLE outcome_credit FIELDS tenant_id, procedure_version_id, credit_class;
