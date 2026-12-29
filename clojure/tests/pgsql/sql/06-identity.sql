\pset tuples_only on
\pset format unaligned
SELECT column_name, identity_generation
  FROM information_schema.columns
 WHERE table_schema = 'public' AND table_name = 'id_sample'
 ORDER BY ordinal_position;
BEGIN;
INSERT INTO public.id_sample DEFAULT VALUES RETURNING id, tag;
ROLLBACK;
