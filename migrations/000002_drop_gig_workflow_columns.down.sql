-- Irreversible hygiene drop: the gig/workflow subsystem is gone and its data
-- with it. Down is a no-op (recreating empty legacy columns has no value).
SELECT 1;
