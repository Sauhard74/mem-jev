DEFINE FIELD IF NOT EXISTS revoked_credit_count ON TABLE procedure_version TYPE option<int>;
DEFINE FIELD IF NOT EXISTS revoked_credit_count ON TABLE lifecycle_decision TYPE option<int> READONLY;
