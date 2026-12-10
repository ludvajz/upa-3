MATCH (f:PidFeed {id: 'pid'}), (a:Stop {id: $start}), (b:Stop {id: $end})
MATCH p = shortestPath((a)-[:NEXT*1..16]->(b))
WHERE all(r IN relationships(p) WHERE r.route_type = 1 AND r.snapshot = f.sha256)
RETURN [s IN nodes(p) | s.name] AS stops,
       [r IN relationships(p) | r.line] AS lines,
       length(p) AS hops;
