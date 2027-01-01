-- Fresh state only: remove the legacy singleton own-profile table now that
-- profiles are generic datums on participant-controlled member documents.
DROP TABLE IF EXISTS big_cabinet_own_profile;
