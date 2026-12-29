\pset tuples_only on
\pset format unaligned
SELECT array_agg(id ORDER BY id) = ARRAY(SELECT generate_series(1, 10000)) FROM public.events;
SELECT array_agg(id ORDER BY id) = ARRAY(SELECT generate_series(1, 10000)) FROM public.backlog;
