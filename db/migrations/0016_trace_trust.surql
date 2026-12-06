DEFINE FIELD IF NOT EXISTS trust ON TABLE trace_run TYPE option<string> ASSERT $value = NONE OR $value IN ["clean", "tainted"];
DEFINE FIELD IF NOT EXISTS trust ON TABLE procedure_version TYPE option<string> ASSERT $value = NONE OR $value = "clean";
