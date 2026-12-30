"""Physical key width, ownership lookup and ordered page probes for local fixture data."""
import json
import random
import string

from evaluator_resolution import query, request, explain, require

PREFIX = "left(name,96), (CASE WHEN length(name)<=96 THEN left(version,64) ELSE '' END) DESC"


def width(hashes):
    rng = random.Random(4096)
    def text(n):
        return ''.join(rng.choices(string.ascii_letters + string.digits, k=n))
    long = text(4088)
    examples = [('repeat', 'n'*4088, '1.0.0'), ('name', long, '1.0.0'),
                ('version', 'x', '1.0.0+'+text(4092-6))]
    # One-byte namespace and two delimiters leave 4093 bytes.
    query("""CREATE TEMP TABLE width_probe(namespace text,name text,version text,owner_id uuid,lookup bytea);
        CREATE FUNCTION pg_temp.probe(n text,v text,k text) RETURNS text LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO width_probe VALUES ('x',n,v,'00000000-0000-0000-0000-000000000001',decode(k,'hex'));
            RETURN 'ok';
        EXCEPTION WHEN program_limit_exceeded OR unique_violation THEN RETURN SQLSTATE;
        END $$""")
    keys = hashes(f'{name}:{v}' for _, name, v in examples)
    for index, expr in [('raw_ref', 'namespace,name,version'), ('raw_owner','owner_id,name,version'),
                        ('raw_name','namespace,name'), ('raw_listing','namespace,name,version DESC'),
                        ('bounded_ref','namespace,lookup'), ('bounded_owner','owner_id,lookup'),
                        ('prefix_listing','namespace,'+PREFIX)]:
        unique = '' if index.endswith(('listing','name')) else 'UNIQUE'
        query(f'CREATE {unique} INDEX width_test ON width_probe({expr})')
        result = {}
        for (shape, name, version), key in zip(examples, keys, strict=True):
            require(len(name)+len(version) == 4093, shape)
            code = query(f"SELECT pg_temp.probe('{name}','{version}','{key}')")[0][0]
            result[shape] = code
            fails = index.startswith('raw') and shape != 'repeat' and (index != 'raw_name' or shape == 'name')
            require(code == ('54000' if fails else 'ok'), (index, shape, code))
        if index.startswith('bounded'):
            require(query(f"SELECT pg_temp.probe('different','1.0.0','{keys[0]}')") == [('23505',)],
                    'collision did not fail closed')
        print(index, result)
        query('DROP INDEX width_test; TRUNCATE width_probe')


def probe(out, rounds, hashes, summary):
    width(hashes)
    sizes = query("""SELECT indexrelname,pg_relation_size(indexrelid) FROM pg_stat_user_indexes
        WHERE relname IN ('evaluators','evaluator_package_releases','evaluator_publisher_versions',
                          'owner_probe','raw_page','prefix_page') ORDER BY 1""")
    (out/'sizes.json').write_text(json.dumps(sizes, indent=2))
    query("""PREPARE raw_owner AS SELECT publication_id FROM evaluator_publisher_versions
        WHERE owner_id=$1 AND name=$2 AND version=$3""")
    query("""PREPARE key_owner AS SELECT publication_id FROM
        (SELECT publication_id,name,version FROM owner_probe WHERE owner_id=$1 AND lookup=decode($4,'hex')
         LIMIT 1) t WHERE name=$2 AND version=$3""")
    owner, name, version, pin, key = query("""SELECT owner_id,name,version,publication_id,encode(lookup,'hex')
        FROM owner_probe WHERE name='eval-50000'""")[0]
    args = [owner, name, version]
    require(not request('key_owner', [owner,'different',version,key])[1], 'owner collision')
    groups = [('owner', [('raw_owner',args), ('key_owner',args+[key])], [(pin,)])]
    for method, table, order, lower in [
            ('raw_list','raw_page','name,version DESC','name >= $2'),
            ('prefix_list','prefix_page',PREFIX+',name,version DESC','left(name,96)>=left($2,96)')]:
        query(f"""PREPARE {method} AS SELECT name,version,id FROM {table}
             WHERE namespace=$1 AND {lower} AND (name>$2 OR (name=$2 AND version<$3))
             ORDER BY {order} LIMIT 64""")
    # Two mutually exclusive ranges. Bound both before merging by exact text.
    vkey = "CASE WHEN length(name)<=96 THEN left(version,64) ELSE '' END"
    order = PREFIX + ',name,version DESC'
    query(f"""PREPARE seek_list(text,text,text) AS SELECT * FROM (
        (SELECT name,version,id FROM prefix_page WHERE namespace=$1
         AND left(name,96)=left($2,96)
         AND ({vkey}) <= (CASE WHEN length($2)<=96 THEN left($3,64) ELSE '' END)
         AND (name>$2 OR (name=$2 AND version<$3)) ORDER BY {order} LIMIT 64)
        UNION ALL
        (SELECT name,version,id FROM prefix_page WHERE namespace=$1 AND left(name,96)>left($2,96)
         ORDER BY {order} LIMIT 64)
        ) candidates ORDER BY name,version DESC LIMIT 64""")
    for ns in ('varied','shared'):
        for step in (0, 24000):
            # The independent reference order never uses a prefix or cursor.
            oracle = query(f"""SELECT name,version,id FROM raw_page WHERE namespace='{ns}'
                            ORDER BY name,version DESC OFFSET {step} LIMIT 65""")
            args = [ns,*oracle[0][:2]]
            groups.append((ns+str(step), [('raw_list', args), ('prefix_list',args), ('seek_list',args)], oracle[1:]))
    # Adversarial prefix ties, including the short name that sorts before its extensions.
    query("""INSERT INTO prefix_page
         SELECT 'ties',repeat('x',96)||CASE WHEN i=0 THEN '' ELSE lpad(i::text,4,'0') END,
                '1.0.0+'||repeat('b',80)||v,lpad(to_hex(i*2+v),32,'0')::uuid
         FROM generate_series(0,1023) i CROSS JOIN generate_series(1,2) v""")
    oracle = query("SELECT name,version,id FROM prefix_page WHERE namespace='ties' ORDER BY name,version DESC")
    for step in (0, 1000, 2046):
        args = ['ties',*oracle[step][:2]]
        groups.append((f'ties{step}', [('prefix_list',args),('seek_list',args)], oracle[step+1:step+65]))
    samples, plans = [], {}
    rng = random.Random(405)
    for shape, specs, expected in groups:
        for method, args in specs:
            require(request(method,args)[1] == expected, (shape,method))
    for shape, specs, expected in groups:
        for i in range(rounds+5):
            for method, args in rng.sample(specs,len(specs)):
                elapsed, got = request(method,args)
                require(got == expected, (shape,method))
                if i >= 5:
                    samples.append((shape,method,elapsed,0))
        for method, args in specs:
            plans[shape+'-'+method] = explain(method,args)
    (out/'index-plans.json').write_text(json.dumps(plans))
    (out/'index-samples.json').write_text(json.dumps(samples))
    summary(samples)
