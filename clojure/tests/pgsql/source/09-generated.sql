DROP TABLE IF EXISTS public.pricing;
CREATE TABLE public.pricing (cost int, total int GENERATED ALWAYS AS (cost * 2) STORED, note text);
INSERT INTO public.pricing (cost, note) VALUES (10, 'copied');
