\pset tuples_only on
\pset format unaligned
BEGIN;
INSERT INTO public.text_defaults DEFAULT VALUES RETURNING state, label, length(empty_text);
ROLLBACK;
