-- The pre-release allowance model cannot authorize a signed agreement. Retain
-- realm custody and its frozen proof, but require explicit new agreements.
DROP TABLE big_cabinet_anchor_intents;
DROP TABLE big_cabinet_anchor_enrollments;
DROP TABLE big_cabinet_anchor_allowances;
