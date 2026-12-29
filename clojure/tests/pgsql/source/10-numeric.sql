DROP TABLE IF EXISTS public.amounts;
CREATE TABLE public.amounts (price numeric(12,2), units decimal(7,0), raw numeric,
                             rounded numeric(7,-2));
INSERT INTO public.amounts VALUES (9.99, 12, 0.123, 1234);
