-- name: live_anchors :many
-- returns: id Vec<u8>, request String, realm Vec<u8>, phase String, version i64, deadline i64
-- into: crate::keyline_drawers::listing::sqlite::AnchorEnrollmentRow
SELECT id
     , request
     , realm
     , phase
     , version
     , deadline
  FROM big_cabinet_anchor_enrollments
 WHERE phase IN ('reserved', 'preparing', 'active')
 ORDER BY deadline, id;
