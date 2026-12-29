DROP TABLE IF EXISTS public.idx_sample;
CREATE TABLE public.idx_sample (a int, b int, c int);
CREATE UNIQUE INDEX sample_pair ON public.idx_sample (b, a) INCLUDE (c);
CREATE INDEX sample_c ON public.idx_sample (c);
CREATE UNIQUE INDEX sample_partial ON public.idx_sample (a) WHERE b IS NULL;
CREATE INDEX sample_expr ON public.idx_sample ((a + 1), b);
