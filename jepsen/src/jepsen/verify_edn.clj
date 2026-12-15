(ns jepsen.verify-edn
  "Offline Jepsen EDN cross-verifier using official Knossos
  (knossos.competition/analysis against knossos.model/cas-register).

  Reads any EDN history emitted by Go clusterbench (`--jepsen-edn`, one EDN map
  per line), validates Jepsen/Knossos structural invariants (monotonic :index,
  process-ID retirement after :info), partitions multi-key histories per key,
  maps missing/deleted register states to a distinct non-nil :absent sentinel so
  Knossos's nil-wildcard :read semantics never mask lost writes, and exits 0 iff
  every key is strictly linearizable (:valid? true)."
  (:require [cheshire.core :as json]
            [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.pprint :as pprint]
            [clojure.string :as str]
            [knossos.competition :as competition]
            [knossos.model :as model])
  (:import (java.io PushbackReader))
  (:gen-class))

(def ^:private absent-sentinel
  "Distinct non-nil value representing an absent/deleted KV entry in
  knossos.model/cas-register so :read {:type :ok :value nil} (not-found) is
  checked strictly instead of matching Knossos's nil-wildcard read rule."
  :absent)

(defn read-edn-history
  "Reads a newline-delimited (or whitespace-delimited) stream of EDN maps from
  path into a vector."
  [path]
  (with-open [r (PushbackReader. (io/reader path))]
    (loop [acc (transient [])]
      (let [form (edn/read {:eof ::eof} r)]
        (if (identical? form ::eof)
          (persistent! acc)
          (do
            (when-not (map? form)
              (throw (ex-info (str "Expected EDN map entry in history, got: " (pr-str form))
                              {:entry form})))
            (recur (conj! acc form))))))))

(defn validate-structure
  "Validates Jepsen/Knossos history invariants before running Knossos:
  - monotonic :index when present
  - required keys (:type, :process, :f)
  - non-nemesis process IDs are never reused after emitting :info"
  [events]
  (loop [idx 0
         prev-index nil
         retired #{}
         errors []]
    (if (>= idx (count events))
      errors
      (let [ev (nth events idx)
            ev-index (:index ev)
            ev-type (:type ev)
            ev-proc (:process ev)
            ev-f (:f ev)
            errs (cond-> errors
                   (or (nil? ev-type) (nil? ev-proc) (nil? ev-f))
                   (conj (str "event " idx " missing required :type/:process/:f: " (pr-str ev)))

                   (and (some? ev-index) (some? prev-index) (<= ev-index prev-index))
                   (conj (str "non-monotonic :index at event " idx ": " ev-index " <= " prev-index))

                   (and (not= ev-proc :nemesis) (contains? retired ev-proc))
                   (conj (str "retired :process " ev-proc " reused after :info at event " idx)))
            next-retired (if (and (not= ev-proc :nemesis) (= ev-type :info))
                           (conj retired ev-proc)
                           retired)]
        (recur (inc idx)
               (if (some? ev-index) ev-index prev-index)
               next-retired
               errs)))))

(defn- keyed-history?
  "Returns true when client operations encode values as [key val] tuples
  (clusterbench Jepsen EDN format)."
  [client-ops]
  (boolean
   (and (seq client-ops)
        (every? (fn [{:keys [f value]}]
                  (if (#{:read :write :delete :cas} f)
                    (and (vector? value) (= 2 (count value)))
                    true))
                client-ops))))

(defn- normalize-register-op
  "Normalizes a single-register operation for knossos.model/cas-register
  initialized with absent-sentinel:
  - :delete -> :write with value :absent
  - :read :ok with nil value -> :read :ok with :absent (strict missing check!)
  - :read :invoke/:fail/:info -> value nil (Knossos read wildcard)
  - :cas [expected new] -> [(if (nil? expected) :absent expected) new]"
  [{:keys [type f value] :as op}]
  (case f
    :delete
    (assoc op :f :write :value absent-sentinel)

    :read
    (if (= type :ok)
      (assoc op :value (if (nil? value) absent-sentinel value))
      (assoc op :value nil))

    :write
    (assoc op :value (if (nil? value) absent-sentinel value))

    :cas
    (if (and (vector? value) (= 2 (count value)))
      (let [[exp new-val] value]
        (assoc op :value [(if (nil? exp) absent-sentinel exp)
                          (if (nil? new-val) absent-sentinel new-val)]))
      op)

    op))

(defn- partition-by-key
  "Partitions client operations into an ordered map of key -> normalized
  single-register history vector."
  [client-ops]
  (if (keyed-history? client-ops)
    (reduce (fn [acc op]
              (let [[k raw-v] (:value op)
                    norm-op (normalize-register-op (assoc op :value raw-v))]
                (update acc k (fnil conj []) norm-op)))
            (array-map)
            client-ops)
    {"<single-register>" (mapv normalize-register-op client-ops)}))

(defn- summarize-knossos-failure
  [res]
  {:valid? (:valid? res)
   :error (:error res)
   :op (when-let [op (:op res)] (pr-str op))
   :last-op (when-let [op (:last-op res)] (pr-str op))
   :previous-ok (when-let [op (:previous-ok res)] (pr-str op))
   :configs (when-let [cs (:configs res)] (count cs))})

(defn verify-file
  "Parses and verifies the Jepsen EDN history at path with official
  knossos.competition/analysis against (knossos.model/cas-register :absent)."
  [path]
  (let [t0 (System/nanoTime)
        events (read-edn-history path)
        struct-errors (validate-structure events)
        nemesis-events (filterv #(= :nemesis (:process %)) events)
        client-ops (filterv #(not= :nemesis (:process %)) events)
        base {:file (str path)
              :total_events (count events)
              :client_events (count client-ops)
              :nemesis_events (count nemesis-events)}]
    (cond
      (seq struct-errors)
      (assoc base
             :valid? false
             :keys_checked 0
             :structure_errors struct-errors
             :elapsed_ms (/ (double (- (System/nanoTime) t0)) 1e6))

      (empty? client-ops)
      (assoc base
             :valid? false
             :keys_checked 0
             :structure_errors ["history contains zero client operations"]
             :elapsed_ms (/ (double (- (System/nanoTime) t0)) 1e6))

      :else
      (let [by-key (partition-by-key client-ops)
            results (mapv (fn [[k subhist]]
                            (let [res (competition/analysis
                                       (model/cas-register absent-sentinel)
                                       subhist)]
                              {:key (str k)
                               :events (count subhist)
                               :valid? (= true (:valid? res))
                               :raw-valid (:valid? res)
                               :failure (when-not (= true (:valid? res))
                                          (summarize-knossos-failure res))}))
                          by-key)
            invalid (filterv #(not (:valid? %)) results)
            all-valid? (and (pos? (count results)) (empty? invalid))]
        (assoc base
               :valid? all-valid?
               :checker "knossos.competition/analysis (knossos.model/cas-register)"
               :keys_checked (count results)
               :invalid_keys (mapv (fn [{:keys [key events raw-valid failure]}]
                                     {:key key
                                      :events events
                                      :valid? raw-valid
                                      :detail failure})
                                   invalid)
               :elapsed_ms (/ (double (- (System/nanoTime) t0)) 1e6))))))

(defn- parse-args [args]
  (loop [xs args
         opts {:format :json :files []}]
    (if (empty? xs)
      opts
      (let [[a b & more] xs]
        (cond
          (or (= a "-h") (= a "--help"))
          (assoc opts :help true)

          (= a "--format")
          (recur more (assoc opts :format (keyword (str/lower-case (or b "json")))))

          (str/starts-with? a "--format=")
          (recur (rest xs) (assoc opts :format (keyword (str/lower-case (subs a (count "--format="))))))

          :else
          (recur (rest xs) (update opts :files conj a)))))))

(defn -main [& args]
  (let [{:keys [help format files]} (parse-args args)]
    (when (or help (empty? files))
      (binding [*out* *err*]
        (println "Usage: lein run -m jepsen.verify-edn [--format json|edn] <history.edn> [more.edn ...]"))
      (System/exit (if help 0 2)))
    (let [reports (mapv verify-file files)
          all-valid? (every? #(= true (:valid? %)) reports)
          output (if (= 1 (count reports))
                   (first reports)
                   {:valid? all-valid?
                    :files_checked (count reports)
                    :reports reports})]
      (case format
        :edn (pprint/pprint output)
        (println (json/generate-string output {:pretty true})))
      (flush)
      (System/exit (if all-valid? 0 1)))))
