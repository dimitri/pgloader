DROP TABLE IF EXISTS public.events, public.backlog;
CREATE TABLE public.events AS
    SELECT id, repeat('x', 500) AS payload FROM generate_series(1, 10000) id;
ANALYZE public.events;
CREATE TABLE public.backlog WITH (autovacuum_enabled = false) AS
    SELECT * FROM public.events WHERE id <= 5000;
ANALYZE public.backlog;
INSERT INTO public.backlog SELECT * FROM public.events WHERE id > 5000;
