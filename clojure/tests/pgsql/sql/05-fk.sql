\pset tuples_only on
\pset format unaligned
SELECT pg_get_constraintdef(oid)
  FROM pg_constraint
 WHERE conrelid = 'public.fk_child'::regclass AND contype = 'f';
