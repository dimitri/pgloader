-- A successful COPY alone does not prove that the target schema was preserved.
COPY (
  SELECT (SELECT count(*) FROM data_only.users) AS users,
         (SELECT count(*) FROM data_only.orders) AS orders,
         (SELECT count(*) FROM data_only.salary_check) AS salaries,
         (SELECT count(*) FROM pg_indexes WHERE schemaname = 'data_only') AS indexes,
         (SELECT count(*) FROM pg_constraint
           WHERE conrelid = 'data_only.users'::regclass AND contype = 'p') AS user_pkeys,
         (SELECT count(*) FROM pg_constraint
           WHERE connamespace = 'data_only'::regnamespace AND contype IN ('f', 'c')) AS foreign_or_check
) TO STDOUT WITH CSV HEADER;
