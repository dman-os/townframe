-- name: route_object_rows :many
-- param: namespace_id i64
-- param: obj_key Vec<u8>
-- param: lo_rev i64
-- param: lo_part Vec<u8>
-- param: with_tie i64
-- param: hi i64
-- param: limit i64
-- returns: part_key Vec<u8>, rev i64, live i64, added_at i64
SELECT part_key
     , rev
     , live
     , added_at
  FROM big_automata_members
 WHERE namespace_id = :namespace_id
   AND obj_key = :obj_key
   AND (rev, part_key) >= (:lo_rev, :lo_part)
   AND (:with_tie OR (rev, part_key) != (:lo_rev, :lo_part))
   AND rev <= :hi
 ORDER BY rev, part_key
 LIMIT :limit
