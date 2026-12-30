-- Synthetic read fixture in a freshly migrated, disposable database.
CREATE EXTENSION pg_stat_statements;
CREATE ROLE reader;
CREATE ROLE limited;
CREATE TABLE blocked (id uuid PRIMARY KEY);
CREATE TEMP TABLE seed(i int, ns text, name text, version text, pin text, digest text, key_hex text);
COPY seed FROM STDIN;
-- ROWS
\.
ALTER TABLE evaluator_package_releases ADD COLUMN lookup bytea NOT NULL CHECK(length(lookup)=32);
INSERT INTO evaluators(id,namespace,name,version,content_hash,wasm_size_bytes,
    interface_name,interface_version,wit_world,abi_contract_hash,abi_adapter,
    runtime,runtime_version,runtime_fingerprint,state)
SELECT lpad(to_hex(i),32,'0')::uuid,ns,name,version,digest,65536,'vigilo:evaluator/evaluator','1.0.0','evaluator',
    repeat('a',64),'vigilo-evaluator-v1@1','wasmtime','fixture',repeat('b',64),
    (CASE WHEN i=769 THEN 'disabled' ELSE 'active' END)::evaluator_state
FROM seed;
INSERT INTO evaluator_package_claims(attempt_id,published) SELECT id,true FROM evaluators;
CREATE TEMP TABLE grants AS SELECT ns, lpad(to_hex(row_number() OVER (ORDER BY ns)),32,'0')::uuid AS owner_id, lpad(to_hex(row_number() OVER (ORDER BY ns)),64,'0') AS key_id
FROM (SELECT DISTINCT ns FROM seed) t;
INSERT INTO evaluator_publisher_signers(owner_id,key_id,public_key_der)
SELECT owner_id,key_id,decode(key_id,'hex') FROM grants;
INSERT INTO evaluator_publisher_keys(namespace,owner_id,key_id) SELECT * FROM grants;
INSERT INTO evaluator_package_releases(namespace,name,version,attempt_id,publication_id,
                                       descriptor,publisher_key_id,lookup)
SELECT ns,name,version,lpad(to_hex(i),32,'0')::uuid,pin,
       jsonb_build_object('archive',jsonb_build_object('blake3',digest)),key_id,decode(key_hex,'hex')
FROM seed JOIN grants USING(ns);
CREATE UNIQUE INDEX bounded_ref ON evaluator_package_releases(namespace,lookup);
CREATE TABLE owner_probe AS SELECT v.*,r.lookup FROM evaluator_publisher_versions v
    JOIN evaluator_package_releases r ON v.first_attempt_id=r.attempt_id;
ALTER TABLE owner_probe ALTER COLUMN lookup SET NOT NULL;
CREATE UNIQUE INDEX bounded_owner ON owner_probe(owner_id,lookup);
INSERT INTO evaluator_http_policies(evaluator_id,uri,method,action)
SELECT lpad(to_hex(i),32,'0')::uuid,'https://example.invalid/'||i,'GET','allow' FROM seed;
GRANT SELECT ON evaluators,evaluator_package_releases,evaluator_http_policies,blocked TO reader,limited;
ALTER TABLE evaluators ENABLE ROW LEVEL SECURITY;
CREATE POLICY visible ON evaluators FOR SELECT TO reader USING(true);
CREATE POLICY visible ON evaluator_package_releases FOR SELECT TO reader USING(true);
CREATE POLICY scoped ON evaluators FOR SELECT TO limited USING
    (namespace <> 'hidden_catalog' AND id NOT IN (SELECT id FROM blocked));
CREATE POLICY scoped ON evaluator_package_releases FOR SELECT TO limited USING
    (namespace <> 'hidden_release');

-- Separate projections avoid the raw listing index influencing prefix plans.
CREATE TABLE raw_page AS SELECT namespace,name,version,id FROM evaluators WHERE state <> 'removed';
CREATE TABLE prefix_page AS TABLE raw_page;
CREATE UNIQUE INDEX raw_order ON raw_page(namespace,name,version DESC);
CREATE INDEX prefix_order ON prefix_page(namespace,(left(name,96)),
    (CASE WHEN length(name)<=96 THEN left(version,64) ELSE '' END) DESC);
VACUUM ANALYZE evaluators;
VACUUM ANALYZE evaluator_package_releases;
VACUUM ANALYZE evaluator_http_policies;
VACUUM ANALYZE evaluator_publisher_versions;
VACUUM ANALYZE owner_probe;
VACUUM ANALYZE raw_page;
VACUUM ANALYZE prefix_page;
-- Compare bulk-built indexes at equal fill settings, independent of insertion order.
-- Recreate the historical tuple controls only on this short-key fixture.
CREATE UNIQUE INDEX tuple_ref ON evaluator_package_releases(namespace,name,version);
CREATE UNIQUE INDEX tuple_owner ON evaluator_publisher_versions(owner_id,name,version);
CREATE ROLE masked;
GRANT SELECT ON evaluators,evaluator_package_releases TO masked;
CREATE POLICY mask_catalog ON evaluators FOR SELECT TO masked USING(true);
CREATE POLICY masked ON evaluator_package_releases FOR SELECT TO masked
    USING(namespace NOT LIKE 'origin%');
