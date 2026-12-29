-- Disposable read models of already authenticated releases. No writes to a real registry.
CREATE EXTENSION pg_stat_statements;
CREATE ROLE reader;
CREATE ROLE limited;
CREATE TABLE direct (
    publication_id text NOT NULL, namespace text NOT NULL, name text NOT NULL,
    version text NOT NULL, evaluator_id uuid NOT NULL REFERENCES evaluators,
    PRIMARY KEY (publication_id, namespace, name, version) INCLUDE (evaluator_id)
);
CREATE UNIQUE INDEX direct_ref ON direct(namespace,name,version);
CREATE TABLE bindings (
    namespace text NOT NULL, name text NOT NULL, version text NOT NULL,
    publication_id text NOT NULL, evaluator_id uuid NOT NULL REFERENCES evaluators,
    PRIMARY KEY (namespace, name, version, publication_id) INCLUDE (evaluator_id)
);
CREATE TEMP TABLE seed AS
SELECT i, lpad(to_hex(i),32,'0')::uuid AS id,
    CASE WHEN i<=4 THEN 'vigilo' WHEN i<=256 THEN 'catalog'
         WHEN i<=512 THEN 'alias'||i WHEN i<=768 THEN 'source'||i
         ELSE 'other'||(i%256) END AS ns,
    'sentiment-basic-en'::text AS name,
    '0.2.'||CASE WHEN i BETWEEN 257 AND 768 THEN 0 ELSE i-1 END AS version,
    'v1:'||lpad(to_hex(CASE WHEN i BETWEEN 257 AND 512 THEN 1 ELSE i END),64,'0') AS pin,
    lpad(to_hex(i),64,'0') AS digest
FROM generate_series(1,65536) i;
-- FROZEN
INSERT INTO evaluators(id,namespace,name,version,content_hash,wasm_size_bytes,
    interface_name,interface_version,wit_world,abi_contract_hash,abi_adapter,
    runtime,runtime_version,runtime_fingerprint,state)
SELECT id,ns,name,version,digest,65536,'vigilo:evaluator/evaluator','1.0.0','evaluator',
    repeat('a',64),'vigilo-evaluator-v1@1','wasmtime','fixture',repeat('b',64),
    (CASE WHEN i=769 THEN 'disabled' ELSE 'active' END)::evaluator_state
FROM seed;
INSERT INTO direct SELECT pin,ns,name,version,id FROM seed;
INSERT INTO bindings SELECT ns,name,version,pin,id FROM seed;
-- Multiple explicitly installed publications for a single execution reference.
INSERT INTO bindings SELECT 'overlap',name,version,pin,id FROM seed WHERE i=1 OR i BETWEEN 513 AND 768;
INSERT INTO bindings SELECT 'renamed',name,version,pin,id FROM seed WHERE i=1;
-- Two live mappings would be ambiguous. One is hidden from the limited role.
INSERT INTO bindings SELECT 'conflict',name,version,pin,id FROM seed WHERE i IN (1,513);
INSERT INTO evaluator_http_policies(evaluator_id,uri,method,action)
SELECT id,'https://example.invalid/'||i,'GET','allow' FROM seed;
GRANT SELECT ON evaluators,direct,bindings,evaluator_http_policies TO reader,limited;
DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['evaluators','direct','bindings'] LOOP
        EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY',t);
        EXECUTE format('CREATE POLICY visible ON %I FOR SELECT TO reader USING (true)',t);
        EXECUTE format('CREATE POLICY scoped ON %I FOR SELECT TO limited USING
            (namespace NOT IN (''source513'',''alias257''))',t);
    END LOOP;
END $$;
VACUUM ANALYZE evaluators;
VACUUM ANALYZE direct;
VACUUM ANALYZE bindings;
VACUUM ANALYZE evaluator_http_policies;
