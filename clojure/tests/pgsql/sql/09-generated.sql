\pset tuples_only on
\pset format unaligned
BEGIN;
UPDATE public.pricing SET cost = 20 RETURNING total, note;
ROLLBACK;
