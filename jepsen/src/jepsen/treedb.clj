(ns jepsen.treedb
  "Official jepsen-io/jepsen verification suite for TreeDB clusterbench
  (Phase 0 via `treedb-cluster-bench serve-jepsen` HTTP bridge) and Phase 1
  standalone `treedb-cluster` daemons.

  Workloads:
    - register : Concurrent read/write/CAS verified with official Knossos
                 (knossos.model/cas-register initialized with :absent sentinel).
    - append   : Concurrent multi-key read/append transactions verified with
                 official Elle (jepsen.tests.cycle.append / elle.list-append)
                 for strict serializability (G0, G1a, G1b, G1c, G2-item, G-single).

  Nemesis modes:
    - http-bridge  : Phase 0 nemesis calling POST /v1/admin/nemesis on
                     serve-jepsen (partition-majorities-ring, partition-one,
                     partition-halves, kill-leader, pause-node, s3-fault, heal).
    - os-container : Phase 1 Docker/SSH OS nemesis (iptables partitions,
                     SIGSTOP/SIGCONT hammer-time, SIGKILL, clock skew).
    - none         : No fault injection."
  (:require [cheshire.core :as json]
            [clj-http.client :as http]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.checker :as checker]
            [jepsen.checker.timeline :as timeline]
            [jepsen.cli :as cli]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [jepsen.independent :as independent]
            [jepsen.nemesis :as nemesis]
            [jepsen.nemesis.time :as nt]
            [jepsen.net :as net]
            [jepsen.os :as os]
            [jepsen.os.debian :as debian]
            [jepsen.tests :as tests]
            [jepsen.tests.cycle.append :as append]
            [knossos.model :as model])
  (:import (java.io IOException)
           (java.net ConnectException SocketTimeoutException))
  (:gen-class))

(def ^:private absent-sentinel :absent)

(def ^:private register-values ["v0" "v1" "v2" "v3" "v4"])

;; ---------------------------------------------------------------------------
;; HTTP Bridge Helpers & Strict :ok / :fail / :info Classification
;; ---------------------------------------------------------------------------

(defn- normalize-base-url [url]
  (str/replace (or url "http://127.0.0.1:18080") #"/+$" ""))

(defn- endpoint-url-for-node [test node]
  (let [node-port (:node-port test)]
    (if (and (= :os-container (:nemesis-mode test))
             (some? node-port)
             (pos? node-port)
             (some? node))
      (str "http://" node ":" node-port)
      (normalize-base-url (:bridge-url test)))))

(defn- post-json
  "POSTs payload as JSON to base-url + path and returns {:status int :body map-or-nil :raw string}."
  [base-url path payload timeout-ms]
  (let [url (str (normalize-base-url base-url) path)
        resp (http/post url
                        {:content-type :json
                         :accept :json
                         :body (json/generate-string payload)
                         :socket-timeout timeout-ms
                         :conn-timeout (min timeout-ms 3000)
                         :throw-exceptions false})
        raw (:body resp)
        parsed (when (and (string? raw) (not (str/blank? raw)))
                 (try
                   (json/parse-string raw true)
                   (catch Exception _ nil)))]
    {:status (:status resp)
     :body parsed
     :raw raw}))

(defn- deterministic-http-reject?
  "True iff status/body represents a deterministic rejection where the mutation
  definitively did NOT take effect (safe to record as :fail rather than :info)."
  [status body]
  (or (contains? #{400 404 405 412 413 501} status)
      (and (map? body) (false? (:ambiguous body)) (not (<= 200 status 299)))))

(defn- classify-http-error
  "Maps a non-200 HTTP response to Jepsen :fail (deterministic rejection or
  side-effect-free read) or :info (ambiguous mutation outcome)."
  [op status body raw mutation?]
  (let [code (keyword (or (:code body) (str "http-" status)))
        msg (or (:error body) raw (str "HTTP " status))
        ev-type (if (or (not mutation?) (deterministic-http-reject? status body))
                  :fail
                  :info)]
    (assoc op :type ev-type :error [code msg])))

(defn- classify-exception
  "Maps a transport exception to :fail for reads and :info for mutations."
  [op ^Throwable e mutation?]
  (let [kind (cond
               (instance? SocketTimeoutException e) :timeout
               (instance? ConnectException e) :connect-error
               (instance? IOException e) :io-error
               :else :exception)]
    (assoc op
           :type (if mutation? :info :fail)
           :error [kind (.getMessage e)])))

;; ---------------------------------------------------------------------------
;; Register Client (Knossos linearizability on /v1/kv/{read,write,cas})
;; ---------------------------------------------------------------------------

(defn- partition-for-key [partitions k]
  (let [p (max 1 (long (or partitions 1)))
        h (if (integer? k)
            (Math/abs (long k))
            (Math/abs (long (hash k))))]
    (inc (mod h p))))

(defrecord RegisterClient [base-url partitions timeout-ms]
  client/Client
  (open! [this test node]
    (assoc this
           :base-url (endpoint-url-for-node test node)
           :partitions (or (:partitions test) 4)
           :timeout-ms (or (:request-timeout-ms test) 3000)))

  (setup! [_ _test] nil)

  (invoke! [_ _test op]
    (let [[k v] (:value op)
          key-str (str "reg-" k)
          part (partition-for-key partitions k)]
      (case (:f op)
        :read
        (try
          (let [{:keys [status body raw]}
                (post-json base-url "/v1/kv/read"
                           {:partition part
                            :key key-str
                            :consistency "linearizable"
                            :timeout_ms timeout-ms}
                           timeout-ms)]
            (if (= 200 status)
              (let [observed (if (:found body) (:value body) absent-sentinel)]
                (assoc op :type :ok :value (independent/tuple k observed)))
              (classify-http-error op status body raw false)))
          (catch Throwable e
            (classify-exception op e false)))

        :write
        (try
          (let [{:keys [status body raw]}
                (post-json base-url "/v1/kv/write"
                           {:partition part
                            :key key-str
                            :value (str v)
                            :timeout_ms timeout-ms}
                           timeout-ms)]
            (if (= 200 status)
              (assoc op :type :ok)
              (classify-http-error op status body raw true)))
          (catch Throwable e
            (classify-exception op e true)))

        :cas
        (let [[exp new-val] v
              exp-exists? (and (some? exp) (not= exp absent-sentinel))
              payload (cond-> {:partition part
                               :key key-str
                               :expected_exists exp-exists?
                               :new_value (str new-val)
                               :timeout_ms timeout-ms}
                        exp-exists? (assoc :expected_value (str exp)))]
          (try
            (let [{:keys [status body raw]}
                  (post-json base-url "/v1/kv/cas" payload timeout-ms)]
              (if (= 200 status)
                (if (:swapped body)
                  (assoc op :type :ok)
                  (assoc op :type :fail :error :cas-mismatch))
                (classify-http-error op status body raw true)))
            (catch Throwable e
              (classify-exception op e true))))

        (assoc op :type :fail :error [:unsupported-op (:f op)]))))

  (teardown! [_ _test] nil)
  (close! [_ _test] nil))

;; ---------------------------------------------------------------------------
;; Elle list-append Client (strict serializability on /v1/txn/append)
;; ---------------------------------------------------------------------------

(defn- elle-mop->json [[f k v]]
  (case f
    :r      {:type "r" :key (str k)}
    :append {:type "append" :key (str k) :value (long v)}
    (throw (ex-info (str "Unsupported Elle micro-op: " (pr-str f)) {:mop [f k v]}))))

(defn- json-mops->elle
  "Reconstructs Elle transaction micro-ops from /v1/txn/append response while
  preserving original key types (integers) and mapping empty list reads [] to
  nil (absent list in Elle list-append)."
  [orig-txn resp-ops]
  (when (not= (count orig-txn) (count resp-ops))
    (throw (ex-info "Server returned mismatched micro-op count in /v1/txn/append"
                    {:expected (count orig-txn) :actual (count resp-ops)})))
  (mapv (fn [[f k v] rop]
          (case f
            :r
            (let [res (:result rop)]
              [:r k (when (seq res) (mapv long res))])

            :append
            [:append k (long (if (some? (:value rop)) (:value rop) v))]))
        orig-txn
        resp-ops))

(defrecord AppendClient [base-url partition timeout-ms]
  client/Client
  (open! [this test node]
    (assoc this
           :base-url (endpoint-url-for-node test node)
           :partition (long (or (:partition test) 1))
           :timeout-ms (or (:request-timeout-ms test) 3000)))

  (setup! [_ _test] nil)

  (invoke! [_ _test op]
    (case (:f op)
      :txn
      (let [txn (:value op)
            read-only? (every? #(= :r (first %)) txn)
            payload {:partition partition
                     :ops (mapv elle-mop->json txn)
                     :timeout_ms timeout-ms}]
        (try
          (let [{:keys [status body raw]}
                (post-json base-url "/v1/txn/append" payload timeout-ms)]
            (if (= 200 status)
              (assoc op
                     :type :ok
                     :value (json-mops->elle txn (:ops body)))
              (classify-http-error op status body raw (not read-only?))))
          (catch Throwable e
            (classify-exception op e (not read-only?)))))

      (assoc op :type :fail :error [:unsupported-op (:f op)])))

  (teardown! [_ _test] nil)
  (close! [_ _test] nil))

;; ---------------------------------------------------------------------------
;; Nemeses: Phase 0 http-bridge + Phase 1 os-container
;; ---------------------------------------------------------------------------

(defn http-bridge-nemesis
  "Phase 0 Jepsen Nemesis driving POST /v1/admin/nemesis on serve-jepsen."
  [base-url timeout-ms seed]
  (let [step-atom (atom 0)]
    (reify nemesis/Nemesis
      (setup! [this _test]
        (try
          (post-json base-url "/v1/admin/nemesis" {:action "heal"} timeout-ms)
          (catch Throwable e
            (warn e "Initial heal during http-bridge nemesis setup failed")))
        this)

      (invoke! [_ _test op]
        (let [step (swap! step-atom inc)
              action (case (:f op)
                       :stop "heal"
                       :heal "heal"
                       (name (:f op)))
              payload (cond-> {:action action
                               :seed (+ (long (or seed 42)) (* 31 step))}
                        (map? (:value op)) (merge (:value op)))]
          (try
            (let [{:keys [status body raw]}
                  (post-json base-url "/v1/admin/nemesis" payload (max timeout-ms 10000))]
              (if (= 200 status)
                (assoc op :value body)
                (assoc op :value {:http_status status
                                  :error (or (:error body) raw)
                                  :code (:code body)})))
            (catch Throwable e
              (warn e "http-bridge nemesis action failed" action)
              (assoc op :value {:error (.getMessage e)})))))

      (teardown! [_ _test]
        (try
          (post-json base-url "/v1/admin/nemesis" {:action "heal"} (max timeout-ms 10000))
          (catch Throwable e
            (warn e "Teardown heal on http-bridge nemesis failed")))))))

(defn- os-kill-process-nemesis
  "Phase 1 OS-level SIGKILL nemesis for standalone treedb-cluster containers."
  [proc-pattern restart-cmd]
  (reify nemesis/Nemesis
    (setup! [this _test] this)
    (invoke! [_ test op]
      (let [nodes (:nodes test)
            target (first (shuffle nodes))]
        (case (:f op)
          (:kill-node :kill-leader)
          (do
            (c/on-nodes test [target]
                        (fn [_ _]
                          (c/su (c/exec :pkill :-9 :-f proc-pattern :|| :true))))
            (assoc op :value {:killed target}))

          (:stop :heal)
          (do
            (when-not (str/blank? restart-cmd)
              (c/on-nodes test nodes
                          (fn [_ _]
                            (c/su (c/exec :sh :-c restart-cmd)))))
            (assoc op :value :restarted))

          (assoc op :value [:ignored (:f op)]))))
    (teardown! [_ _test] nil)))

(defn- build-os-container-nemesis [faults proc-pattern restart-cmd]
  (let [fault-set (set faults)]
    (cond
      (contains? fault-set :partition-majorities-ring)
      (nemesis/partition-majorities-ring)

      (contains? fault-set :partition-halves)
      (nemesis/partition-random-halves)

      (contains? fault-set :partition-one)
      (nemesis/partition-random-node)

      (contains? fault-set :pause-node)
      (nemesis/hammer-time proc-pattern)

      (or (contains? fault-set :kill-leader) (contains? fault-set :kill-node))
      (os-kill-process-nemesis proc-pattern restart-cmd)

      (contains? fault-set :clock)
      (nt/clock-nemesis)

      :else
      nemesis/noop)))

(defn- parse-faults [raw]
  (let [s (str/lower-case (str/trim (or raw "partition-majorities-ring")))]
    (cond
      (or (str/blank? s) (= s "none")) []
      (= s "all") [:partition-majorities-ring :partition-one :partition-halves
                   :kill-leader :pause-node :s3-fault]
      :else (->> (str/split s #",")
                 (map str/trim)
                 (remove str/blank?)
                 (mapv keyword)))))

(defn- nemesis-generator [mode faults interval-sec]
  (let [interval (max 1 (long (or interval-sec 3)))]
    (if (or (= mode :none) (empty? faults))
      nil
      (case mode
        :http-bridge
        (cycle
         (mapcat (fn [fault]
                   [(gen/sleep interval)
                    {:type :info :f fault}
                    (gen/sleep interval)
                    {:type :info :f :heal}])
                 faults))

        :os-container
        (let [start-f (let [f (first faults)]
                        (if (#{:kill-node :kill-leader} f) f :start))]
          (cycle
           [(gen/sleep interval)
            {:type :info :f start-f}
            (gen/sleep interval)
            {:type :info :f :stop}]))

        nil))))

(defn- nemesis-final-stop [mode faults]
  (when (and (not= mode :none) (seq faults))
    (case mode
      :http-bridge {:type :info :f :heal}
      :os-container {:type :info :f :stop}
      nil)))

;; ---------------------------------------------------------------------------
;; Workloads
;; ---------------------------------------------------------------------------

(defn- group-size-for-concurrency
  "Selects a per-key concurrency group size that evenly divides total
  concurrency (required by jepsen.independent/concurrent-generator)."
  [concurrency]
  (let [c (max 1 (long concurrency))]
    (cond
      (zero? (mod c 2)) 2
      (zero? (mod c 3)) 3
      (zero? (mod c 5)) 5
      :else c)))

(defn- register-op-gen [_k]
  (let [r   (fn [_ _] {:type :invoke :f :read :value nil})
        w   (fn [_ _] {:type :invoke :f :write :value (rand-nth register-values)})
        cas (fn [_ _]
              (let [exp (rand-nth (conj register-values absent-sentinel))
                    nxt (rand-nth register-values)]
                {:type :invoke :f :cas :value [exp nxt]}))]
    (gen/mix [r r w cas])))

(defn- register-workload [opts]
  (let [concurrency (max 1 (long (or (:concurrency opts) 4)))
        grp-size (group-size-for-concurrency concurrency)
        ops-per-key (max 12 (* grp-size 12))]
    {:client (->RegisterClient nil nil nil)
     :generator (independent/concurrent-generator
                 grp-size
                 (range)
                 (fn [k]
                   (->> (register-op-gen k)
                        (gen/limit ops-per-key))))
     :checker (independent/checker
               (checker/compose
                {:linearizable (checker/linearizable
                                {:model (model/cas-register absent-sentinel)
                                 :algorithm :linear})
                 :timeline (timeline/html)}))}))

(defn- append-workload [opts]
  (let [model-kw (keyword (or (:consistency-model opts) "strict-serializable"))
        w (append/test {:key-count (or (:key-count opts) 4)
                        :min-txn-length 1
                        :max-txn-length (or (:max-txn-length opts) 4)
                        :max-writes-per-key (or (:max-writes-per-key opts) 32)
                        :consistency-models [model-kw]})]
    {:client (->AppendClient nil nil nil)
     :generator (:generator w)
     :checker (:checker w)}))

;; ---------------------------------------------------------------------------
;; Test Assembly & CLI
;; ---------------------------------------------------------------------------

(defn treedb-test
  "Constructs a complete Jepsen test map for either Phase 0 (http-bridge) or
  Phase 1 (os-container) verification."
  [opts]
  (let [workload-kw (keyword (str/lower-case (or (:workload opts) "register")))
        nem-mode (keyword (str/lower-case (or (:nemesis-mode opts) "http-bridge")))
        faults (parse-faults (:nemesis opts))
        workload (case workload-kw
                   :register (register-workload opts)
                   :append   (append-workload opts)
                   (throw (ex-info (str "Unknown --workload: " workload-kw)
                                   {:workload workload-kw})))
        rate (max 1 (long (or (:rate opts) 20)))
        time-limit (max 5 (long (or (:time-limit opts) 15)))
        nem-interval (max 1 (long (or (:nemesis-interval opts) 3)))
        nem-impl (case nem-mode
                   :none nemesis/noop
                   :http-bridge (http-bridge-nemesis (:bridge-url opts)
                                                     (or (:request-timeout-ms opts) 3000)
                                                     (or (:seed opts) 42))
                   :os-container (build-os-container-nemesis faults
                                                             (or (:process-name opts) "treedb-cluster")
                                                             (:restart-cmd opts))
                   (throw (ex-info (str "Unknown --nemesis-mode: " nem-mode)
                                   {:nemesis-mode nem-mode})))
        nem-gen (nemesis-generator nem-mode faults nem-interval)
        stop-op (nemesis-final-stop nem-mode faults)
        main-gen (->> (:generator workload)
                      (gen/stagger (/ 1 rate))
                      (gen/nemesis nem-gen)
                      (gen/time-limit time-limit))
        full-gen (if stop-op
                   (gen/phases main-gen
                               (gen/log "Healing nemesis and letting cluster recover")
                               (gen/nemesis stop-op)
                               (gen/sleep 1))
                   main-gen)
        nodes (if (seq (:nodes opts))
                (:nodes opts)
                ["n1" "n2" "n3"])
        test-name (str "treedb-" (name workload-kw) "-" (name nem-mode)
                       "-" (if (seq faults)
                             (str/join "+" (map name faults))
                             "none"))]
    (merge tests/noop-test
           opts
           {:name test-name
            :nodes nodes
            :os (if (= nem-mode :os-container) debian/os os/noop)
            :net (if (= nem-mode :os-container) net/iptables net/noop)
            :ssh (if (= nem-mode :os-container)
                   (:ssh opts)
                   {:dummy? true})
            :db db/noop
            :pure-generators true
            :workload workload-kw
            :nemesis-mode nem-mode
            :client (:client workload)
            :nemesis nem-impl
            :generator full-gen
            :checker (checker/compose
                      {:workload (:checker workload)
                       :stats (checker/stats)
                       :exceptions (checker/unhandled-exceptions)})})))

(def cli-opts
  [[nil "--bridge-url URL" "Base HTTP URL of `treedb-cluster-bench serve-jepsen`"
    :default "http://127.0.0.1:18080"]
   [nil "--workload NAME" "Workload to run: register (Knossos) | append (Elle list-append)"
    :default "register"
    :validate [#(contains? #{"register" "append"} (str/lower-case %))
               "Must be 'register' or 'append'"]]
   [nil "--nemesis-mode MODE" "Nemesis execution mode: http-bridge | os-container | none"
    :default "http-bridge"
    :validate [#(contains? #{"http-bridge" "os-container" "none"} (str/lower-case %))
               "Must be 'http-bridge', 'os-container', or 'none'"]]
   [nil "--nemesis FAULTS" "Comma-separated faults (partition-majorities-ring,partition-one,partition-halves,kill-leader,pause-node,s3-fault,clock,all,none)"
    :default "partition-majorities-ring"]
   [nil "--nemesis-interval SEC" "Seconds between nemesis fault start and heal"
    :default 3
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be a positive integer"]]
   [nil "--partitions N" "Partition count for register workload routing"
    :default 4
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be a positive integer"]]
   [nil "--partition N" "Partition ID for atomic append workload transactions"
    :default 1
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be a positive integer"]]
   [nil "--rate N" "Target client operation rate (ops/sec)"
    :default 20
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be a positive integer"]]
   [nil "--key-count N" "Active key pool size for Elle append workload"
    :default 4
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be a positive integer"]]
   [nil "--max-txn-length N" "Maximum micro-ops per Elle list-append transaction"
    :default 4
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be a positive integer"]]
   [nil "--max-writes-per-key N" "Maximum appends per key before Elle rotates keys"
    :default 32
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be a positive integer"]]
   [nil "--consistency-model MODEL" "Elle consistency model (default: strict-serializable)"
    :default "strict-serializable"]
   [nil "--request-timeout-ms MS" "Per-request HTTP timeout in milliseconds"
    :default 3000
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be a positive integer"]]
   [nil "--seed N" "Deterministic PRNG seed passed to http-bridge nemesis"
    :default 42
    :parse-fn #(Long/parseLong %)]
   [nil "--node-port PORT" "Per-node HTTP port when running Phase 1 os-container mode"
    :default 0
    :parse-fn #(Long/parseLong %)]
   [nil "--process-name NAME" "Process pattern for os-container hammer-time / kill nemesis"
    :default "treedb-cluster"]
   [nil "--restart-cmd CMD" "Shell command to restart killed process in os-container mode"
    :default ""]])

(defn -main [& args]
  (cli/run! (merge (cli/single-test-cmd {:test-fn treedb-test
                                         :opt-spec cli-opts})
                   (cli/serve-cmd))
            args))
