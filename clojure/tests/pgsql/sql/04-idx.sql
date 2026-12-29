\pset tuples_only on
\pset format unaligned
SELECT indisunique, indnkeyatts, pg_get_indexdef(indexrelid, 1, true),
       pg_get_indexdef(indexrelid, 2, true)
  FROM pg_index
 WHERE indrelid = 'public.idx_sample'::regclass
 ORDER BY indisunique;
