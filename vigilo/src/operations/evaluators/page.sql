-- $5 includes one lookahead row. Seek only through caller-visible matching
-- entries. Never consult the private directory to discover group membership.
WITH RECURSIVE
position AS (
    SELECT left(k,2048) AS head, substr(k,2049) AS tail
    FROM (SELECT coalesce(vigilo_evaluator_order($3,$4),'') COLLATE "C" AS k) cursor_key
),
eligible AS NOT MATERIALIZED (
    SELECT id,order_head,order_tail,order_group FROM evaluators
    WHERE namespace=$1 AND state <> 'removed'
      AND ($2::text IS NULL OR name ILIKE $2 OR coalesce(description,'') ILIKE $2
           OR coalesce(state_reason,'') ILIKE $2 OR tags::text ILIKE $2 OR metadata::text ILIKE $2)
),
-- Only the cursor's own group can have no remaining eligible suffixes.
heads AS (
    (SELECT order_head,order_group,1 AS depth FROM eligible
     WHERE order_group IS NOT NULL AND order_head >= (SELECT head FROM position)
     ORDER BY order_head LIMIT 1)
    UNION ALL
    SELECT next_head.*,h.depth+1 FROM heads h
    CROSS JOIN LATERAL (
        SELECT order_head,order_group FROM eligible
        WHERE order_group IS NOT NULL AND order_head > h.order_head
        ORDER BY order_head LIMIT 1
    ) next_head WHERE h.depth <= $5
),
hits AS (
    (SELECT id,order_head,order_tail FROM eligible
     WHERE order_group IS NULL AND order_head > (SELECT head FROM position)
     ORDER BY order_head LIMIT $5)
    UNION ALL
    SELECT x.id,h.order_head,x.order_tail FROM heads h
    CROSS JOIN LATERAL (
        SELECT id,order_tail FROM eligible
        WHERE order_group=h.order_group AND order_group IS NOT NULL
          AND order_tail > CASE WHEN h.order_head=(SELECT head FROM position)
                                THEN (SELECT tail FROM position) ELSE '' END
        ORDER BY order_tail LIMIT $5
    ) x
),
-- Bound the narrow merge before constructing any descriptors.
chosen AS MATERIALIZED (
    SELECT id FROM hits ORDER BY order_head,order_tail LIMIT $5
),
candidates AS MATERIALIZED (
    SELECT e.name,e.version,{descriptor} AS payload FROM chosen JOIN evaluators e USING(id)
),
charged AS (
    SELECT *,sum(octet_length(payload::text)) OVER
        (ORDER BY name COLLATE "C",version COLLATE "C" DESC) AS bytes FROM candidates
)
SELECT name,version,CASE WHEN bytes<=$6 THEN payload END FROM charged
ORDER BY name COLLATE "C",version COLLATE "C" DESC
