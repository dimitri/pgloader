;; A buffered result would exceed the 128 MiB test heap.
(require '[pgloader.source.pgsql :as pg]
         '[pgloader.source.protocol :as source])

(let [src (pg/create-source {:host "source" :db "source" :user "pgloader"
                             :password "pgloader" :raw "pgsql://source/source"} {})
      conn (.-conn src)]
  (try
    (let [sql "SELECT repeat('x', 1024) FROM generate_series(1, 200000)"
          rows (:rows (source/read-query src sql))]
      (assert (not (.getAutoCommit conn)))
      (assert (= 200000 (reduce (fn [n _] (inc n)) 0 rows)))
      (assert (.getAutoCommit conn)))
    ;; Fail on a later fetch, after read-query has returned.
    (try
      (dorun (:rows (source/read-query src "SELECT 1 / (i - 1500) FROM generate_series(1, 2000) i")))
      (assert false "expected division by zero")
      (catch java.sql.SQLException e
        (assert (= "22012" (.getSQLState e)))))
    (assert (.getAutoCommit conn))
    (assert (= [["1"]] (vec (:rows (source/read-query src "SELECT 1")))))
    ;; A transaction opened by the caller must remain under its control.
    (.setAutoCommit conn false)
    (dorun (:rows (source/read-query src "SELECT 1")))
    (assert (not (.getAutoCommit conn)))
    (.rollback conn)
    (finally
      (source/close! src))))
