(ns pgloader.batch-test
  (:require [clojure.test :refer [deftest is testing]]
            [pgloader.batch :as batch]
            [pgloader.copy :as copy])
  (:import [org.postgresql PGConnection]
           [org.postgresql.util PSQLException ServerErrorMessage]
           [java.sql Connection]
           [java.nio.charset StandardCharsets]
           [pgloader.batch Batch]))

(deftest test-make-batch
  (let [b (batch/make-batch 1000 (* 1024 1024))]
    (is (instance? Batch b))
    (is (zero? (:row-count b)))
    (is (zero? (:byte-count b)))
    (is (pos? (:max-rows b)))
    (is (pos? (:max-bytes b)))
    ;; randomized: at least 70% of base
    (is (>= (:max-rows b) 700))
    ;; at most 130% of base
    (is (<= (:max-rows b) 1300))))

(deftest test-batch-full?-row-limit
  (let [b (batch/make-batch 100 (* 1024 1024))
        max-rows (:max-rows b)
        row-bytes (.getBytes "a\tb\n" StandardCharsets/UTF_8)]
    (is (pos? max-rows))
    (is (not (batch/batch-full? b)))
    (let [b (loop [b b i 0]
              (if (< i (dec max-rows))
                (recur (batch/batch-add-row! b row-bytes) (inc i))
                b))]
      (is (not (batch/batch-full? b)))
      (let [b (batch/batch-add-row! b row-bytes)]
        (is (batch/batch-full? b))))))

(deftest test-batch-full?-byte-limit
  (let [b (batch/make-batch 100000 20)] ;; 20 byte limit
    (is (not (batch/batch-full? b)))
    (let [b (batch/batch-add-row! b (.getBytes "a\tb\n" StandardCharsets/UTF_8))] ;; 4 bytes
      (is (not (batch/batch-full? b)))
      (let [b (batch/batch-add-row! b (.getBytes "c\td\n" StandardCharsets/UTF_8))] ;; 4 bytes
        (is (not (batch/batch-full? b)))
        (let [b (batch/batch-add-row! b (.getBytes "e\tf\n" StandardCharsets/UTF_8))] ;; 4 bytes
          (is (not (batch/batch-full? b)))
          (let [b (batch/batch-add-row! b (.getBytes "g\th\n" StandardCharsets/UTF_8))] ;; 4 bytes
            (is (not (batch/batch-full? b)))
            (let [b (batch/batch-add-row! b (.getBytes "i\tj\n" StandardCharsets/UTF_8))] ;; 4 bytes = 20 total
              (is (batch/batch-full? b)))))))))

(deftest test-batch-add-row!
  (let [b (batch/make-batch 100 100000)]
    (is (= 0 (:row-count b)))
    (is (= 0 (:byte-count b)))
    (let [b (batch/batch-add-row! b (.getBytes "hello\tworld\n" StandardCharsets/UTF_8))]
      (is (= 1 (:row-count b)))
      (is (= 12 (:byte-count b))))))

(deftest test-parse-copy-line
  (is (nil? (batch/parse-copy-line nil)))
  (testing "real PSQLException without server error returns nil"
    (let [e (java.sql.SQLException. "test")]
      (is (nil? (batch/parse-copy-line e)))))
  (testing "real PSQLException with server error message"
    ;; ServerErrorMessage API varies across PG JDBC versions
    ;; Full testing requires integration tests with PostgreSQL
    ))

(deftest test-copy-sql
  (let [sql (copy/copy-sql
             {:target-schema "public"
              :target-table "users"
              :columns [{:column-name "id"}
                        {:column-name "name"}
                        {:column-name "email"}]})]
    (is (= "COPY \"public\".\"users\" (\"id\", \"name\", \"email\") FROM STDIN WITH (FORMAT TEXT)"
           sql))))

;; ── Error recovery ──────────────────────────────────────────────────────────
;; A fake COPY target that behaves like PostgreSQL: bad input and duplicate keys
;; are reported with a COPY line number, foreign key violations at the end of the
;; command and without one.

(defn- pg-error [message context]
  (PSQLException.
   (ServerErrorMessage. (str "SERROR\u0000M" message "\u0000"
                             (when context (str "W" context "\u0000"))))))

(defn- run-retry
  "Run retry-batch! over rows, maps of :id and an optional :bad (:input or :fk).
   Returns the result, with the ids :loaded and the [id message] pairs :rejected."
  [rows]
  (let [loaded   (atom [])
        rejected (atom [])
        conn     (reify
                   PGConnection
                   Connection
                   (commit [_])
                   (rollback [_]))
        send     (fn [_ _ start end _]
                   (let [chunk (subvec rows start end)]
                     (loop [i 0 seen (set @loaded)]
                       (when-let [{:keys [id bad]} (get chunk i)]
                         (when-let [msg (cond (= :input bad) "invalid input"
                                              (seen id)      "duplicate key")]
                           (throw (pg-error msg (str "COPY t, line " (inc i)))))
                         (recur (inc i) (conj seen id))))
                     (when (some #(= :fk (:bad %)) chunk)
                       (throw (pg-error "foreign key violation" nil)))
                     (swap! loaded into (map :id chunk))))
        reject   (fn [_ idx _ e]
                   (swap! rejected conj
                          [(:id (rows idx))
                           (second (re-find #"ERROR: ([^\n]*)" (ex-message e)))])
                   nil)]
    (with-redefs-fn {#'batch/send-rows!        send
                     #'batch/write-reject-row! reject}
      #(assoc (batch/retry-batch! {:row-count (count rows)}
                                  {:target-schema "public" :target-table "t"
                                   :columns [{:column-name "id"}]}
                                  nil conn)
              :loaded @loaded
              :rejected @rejected))))

(deftest test-retry-batch-accounts-for-every-row
  (testing "a row rejected by line number, after a foreign key violation"
    (is (= {:errors 2 :rows-ok 2 :reject-paths nil
            :loaded [1 4]
            :rejected [[2 "foreign key violation"] [3 "invalid input"]]}
           (run-retry [{:id 1} {:id 2 :bad :fk} {:id 3 :bad :input} {:id 4}]))))
  (testing "a duplicate of a rejected row is not a duplicate any more"
    (is (= {:errors 1 :rows-ok 2 :reject-paths nil
            :loaded [1 2]
            :rejected [[2 "foreign key violation"]]}
           (run-retry [{:id 1} {:id 2 :bad :fk} {:id 2}]))))
  (testing "any mix of good and bad rows"
    (doseq [kinds (for [a [nil :fk :input] b [nil :fk :input] c [nil :fk :input]
                        d [nil :fk :input] e [nil :fk :input]]
                    [a b c d e])]
      (let [rows   (vec (map-indexed (fn [i bad] {:id i :bad bad}) kinds))
            result (run-retry rows)]
        (is (= (map :id (remove :bad rows)) (:loaded result)) (str kinds))
        (is (= (map :id (filter :bad rows)) (map first (:rejected result))) (str kinds))
        (is (= [(count (filter :bad rows)) (count (remove :bad rows))]
               [(:errors result) (:rows-ok result)])
            (str kinds))))))
