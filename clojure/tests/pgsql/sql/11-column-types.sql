SELECT a.attname, format_type(a.atttypid, a.atttypmod) AS type,
       pg_get_expr(d.adbin, d.adrelid) AS default
  FROM pg_attribute a
  LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
 WHERE a.attrelid = 'column_types.kept'::regclass AND a.attnum > 0
 ORDER BY a.attnum;
SELECT * FROM column_types.kept;
