\pset tuples_only on
\pset format unaligned
SELECT attname, format_type(atttypid, atttypmod)
  FROM pg_attribute
 WHERE attrelid = 'public.amounts'::regclass AND attnum > 0
 ORDER BY attnum;
SELECT price, units, raw, rounded FROM public.amounts;
