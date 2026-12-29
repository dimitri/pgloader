DROP TABLE IF EXISTS public.fk_child, public.fk_parent;
CREATE TABLE public.fk_parent (a int, b int, PRIMARY KEY (a, b));
CREATE TABLE public.fk_child (x int, y int,
    FOREIGN KEY (y, x) REFERENCES public.fk_parent (a, b) ON DELETE CASCADE);
