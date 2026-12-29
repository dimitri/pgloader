DROP TABLE IF EXISTS public.text_defaults;
CREATE TABLE public.text_defaults (state text DEFAULT 'ready',
                                   label varchar(80) DEFAULT 'O''Brien',
                                   empty_text text DEFAULT '');
