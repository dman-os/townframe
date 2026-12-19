-- name: all_member_rows :many
-- param: namespace_id i64
-- param: lo_rev i64
-- param: lo_obj Vec<u8>
-- param: lo_part Vec<u8>
-- param: with_tie i64
-- param: hi i64
-- param: limit i64
-- returns: obj_key Vec<u8>, part_key Vec<u8>, rev i64, live i64, added_at i64
SELECT obj_key
     , part_key
     , rev
     , live
     , added_at
  FROM big_automata_members
 WHERE namespace_id = :namespace_id
   AND (rev, obj_key, part_key) >= (:lo_rev, :lo_obj, :lo_part)
   AND (:with_tie OR (rev, obj_key, part_key) != (:lo_rev, :lo_obj, :lo_part))
   AND rev <= :hi
 ORDER BY rev, obj_key, part_key
 LIMIT :limit
