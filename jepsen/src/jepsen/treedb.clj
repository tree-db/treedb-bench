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
                     partition-halves, kill-leader, kill-node, pause-node,
                     s3-fault, heal) with upfront /v1/health capability checks
                     and a strict nemesis-checker.
    - os-container : Phase 1 Docker/SSH OS nemesis composed via
                     jepsen.nemesis/compose (iptables partitions, SIGSTOP/SIGCONT
                     hammer-time, honest SIGKILL with /v1/health leader lookup,
                     and clock skew).
    - none         : No fault injection."
  (:require [cheshire.core :as json]
            [clj-http.client :as http]
            [clojure.string :as str]
            [clojure.tools.logging :refer [warn]]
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
            [jepsen.store :as store]
            [jepsen.tests :as tests]
            [jepsen.tests.cycle.append :as append]
            [knossos.model :as model])
  (:import (java.io File IOException)
           (java.net ConnectException SocketTimeoutException)
           (java.util UUID))
  (:gen-class))

(def ^:private absent-sentinel :absent)

(def ^:private register-values ["v0" "v1" "v2" "v3" "v4"])

(def ^:private http-bridge-supported-faults
  "Disruptive faults selectable via --nemesis in http-bridge mode.
  Recovery-only actions (:heal, :restart-node, :resume-node) are invoked
  internally during recovery phases and are excluded from --nemesis."
  #{:partition-one
    :partition-halves
    :partition-majorities-ring
    :kill-leader
    :kill-node
    :pause-node
    :s3-fault})

(def ^:private os-container-supported-faults
  #{:partition-majorities-ring
    :partition-halves
    :partition-one
    :pause-node
    :kill-node
    :kill-leader
    :clock})

(def ^:private http-bridge-fault-capabilities
  {:partition-majorities-ring :link_matrix
   :partition-halves          :link_matrix
   :pause-node                :pause_node
   :s3-fault                  :s3_fault_foreground
   :kill-leader               :leader_aware})

;; ---------------------------------------------------------------------------
;; Key Namespace Isolation & HTTP Bridge Helpers
;; ---------------------------------------------------------------------------

(defn generate-run-namespace
  "Generates a unique per-test key prefix so successive Jepsen runs against a
  persistent bridge or cluster never collide on prior register/list state."
  []
  (str "j-" (System/currentTimeMillis) "-"
       (subs (str/replace (str (UUID/randomUUID)) "-" "") 0 8)))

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

(defn- get-json
  "GETs base-url + path and returns {:status int :body map-or-nil :raw string}."
  [base-url path timeout-ms]
  (let [url (str (normalize-base-url base-url) path)
        resp (http/get url
                       {:accept :json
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

(defn validate-http-bridge-capabilities!
  "Queries GET /v1/health on base-url and fails fast if the wrapped driver lacks
  capabilities required by workload-kw, requested partition bounds, or any
  requested fault."
  ([base-url workload-kw faults timeout-ms]
   (validate-http-bridge-capabilities! base-url workload-kw faults timeout-ms {}))
  ([base-url workload-kw faults timeout-ms opts]
   (let [{:keys [status body raw]} (get-json base-url "/v1/health" (max timeout-ms 5000))]
     (when-not (and (= 200 status) (true? (:ok body)))
       (throw (ex-info (str "Preflight GET /v1/health failed on " base-url
                            " (status=" status "): " (or (:error body) raw))
                       {:bridge-url base-url :status status :body body})))
     (let [caps (:capabilities body)
           driver (:driver body)
           bridge-parts (:partitions body)]
       (when (and (integer? bridge-parts) (pos? bridge-parts))
         (when (= workload-kw :register)
           (let [req-parts (long (or (:partitions opts) 1))]
             (when (> req-parts bridge-parts)
               (throw (ex-info (str "Requested --partitions (" req-parts
                                    ") exceeds bridge /v1/health partitions (" bridge-parts ")")
                               {:driver driver
                                :workload workload-kw
                                :requested-partitions req-parts
                                :bridge-partitions bridge-parts})))))
         (when (= workload-kw :append)
           (let [req-part (long (or (:partition opts) 1))]
             (when (> req-part bridge-parts)
               (throw (ex-info (str "Requested --partition (" req-part
                                    ") exceeds bridge /v1/health partitions (" bridge-parts ")")
                               {:driver driver
                                :workload workload-kw
                                :requested-partition req-part
                                :bridge-partitions bridge-parts}))))))
       (when (and (= workload-kw :register) (not (true? (:cas caps))))
         (throw (ex-info (str "Driver " (pr-str driver) " lacks required :cas capability for register workload")
                         {:driver driver :capabilities caps :workload workload-kw})))
       (when (and (= workload-kw :append) (not (true? (:append_txn caps))))
         (throw (ex-info (str "Driver " (pr-str driver) " lacks required :append_txn capability for append workload")
                         {:driver driver :capabilities caps :workload workload-kw})))
       (doseq [fault faults]
         (when-let [req-cap (get http-bridge-fault-capabilities fault)]
           (when-not (true? (get caps req-cap))
             (let [hint (when (= fault :s3-fault)
                          "; use a foreground object-store driver such as --driver s3cas to exercise --nemesis s3-fault")]
               (throw (ex-info (str "Driver " (pr-str driver) " does not support requested http-bridge nemesis fault "
                                    (name fault) " (capability " (name req-cap) "=false)" (or hint ""))
                               {:driver driver
                                :fault fault
                                :required-capability req-cap
                                :capabilities caps}))))))
       body))))

(defn- resolve-http-bridge-all-faults
  "Resolves `--nemesis all` for http-bridge mode using /v1/health capabilities
  so foreground-S3 drivers (s3cas) include :s3-fault while Raft/Safekeeper
  drivers exclude :s3-fault and include link-matrix partitions."
  [base-url timeout-ms]
  (let [{:keys [status body]} (get-json base-url "/v1/health" (max timeout-ms 5000))
        caps (:capabilities body)
        nodes (long (or (:nodes body) 0))]
    (if (and (= 200 status) (map? caps))
      (cond-> []
        (and (true? (:link_matrix caps)) (>= nodes 3)) (conj :partition-majorities-ring)
        (and (true? (:link_matrix caps)) (>= nodes 2)) (conj :partition-halves)
        (>= nodes 2)                                   (conj :partition-one)
        true                                           (conj :kill-node)
        (true? (:leader_aware caps))                   (conj :kill-leader)
        (true? (:pause_node caps))                     (conj :pause-node)
        (true? (:s3_fault_foreground caps))            (conj :s3-fault))
      [:partition-majorities-ring :partition-one :partition-halves
       :kill-node :kill-leader :pause-node])))

;; ---------------------------------------------------------------------------
;; Register Client (Knossos linearizability on /v1/kv/{read,write,cas})
;; ---------------------------------------------------------------------------

(defn- partition-for-key [partitions k]
  (let [p (max 1 (long (or partitions 1)))
        h (if (integer? k)
            (Math/abs (long k))
            (Math/abs (long (hash k))))]
    (inc (mod h p))))

(defn- register-wire-key [key-prefix k]
  (if (str/blank? key-prefix)
    (str "reg-" k)
    (str key-prefix "/reg-" k)))

(defrecord RegisterClient [base-url partitions key-prefix timeout-ms]
  client/Client
  (open! [this test node]
    (assoc this
           :base-url (endpoint-url-for-node test node)
           :partitions (or (:partitions test) 4)
           :key-prefix (:key-prefix test)
           :timeout-ms (or (:request-timeout-ms test) 3000)))

  (setup! [_ _test] nil)

  (invoke! [_ _test op]
    (let [[k v] (:value op)
          key-str (register-wire-key key-prefix k)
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
              (if (and (map? body)
                       (boolean? (:found body))
                       (or (false? (:found body)) (string? (:value body))))
                (let [observed (if (:found body) (:value body) absent-sentinel)]
                  (assoc op :type :ok :value (independent/tuple k observed)))
                (assoc op :type :info :error :malformed-response :malformed-body body))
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
              (if (and (map? body) (true? (:ok body)))
                (assoc op :type :ok)
                (assoc op :type :info :error :malformed-response :malformed-body body))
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
                (if (and (map? body) (boolean? (:swapped body)))
                  (if (:swapped body)
                    (assoc op :type :ok)
                    (assoc op :type :fail :error :cas-mismatch))
                  (assoc op :type :info :error :malformed-response :malformed-body body))
                (classify-http-error op status body raw true)))
            (catch Throwable e
              (classify-exception op e true))))

        (assoc op :type :fail :error [:unsupported-op (:f op)]))))

  (teardown! [_ _test] nil)
  (close! [_ _test] nil))

;; ---------------------------------------------------------------------------
;; Elle list-append Client (strict serializability on /v1/txn/append)
;; ---------------------------------------------------------------------------

(defn- append-wire-key [key-prefix k]
  (if (str/blank? key-prefix)
    (str k)
    (str key-prefix "/list-" k)))

(defn- elle-mop->json [key-prefix [f k v]]
  (let [wire-k (append-wire-key key-prefix k)]
    (case f
      :r      {:type "r" :key wire-k}
      :append {:type "append" :key wire-k :value (long v)}
      (throw (ex-info (str "Unsupported Elle micro-op: " (pr-str f)) {:mop [f k v]})))))

(defn- valid-int64?
  "Returns true iff x is an integer within signed 64-bit Long bounds so calling
  (long x) cannot throw IllegalArgumentException on out-of-range JSON BigInt."
  [x]
  (and (integer? x)
       (<= Long/MIN_VALUE x Long/MAX_VALUE)))

(defn- decode-append-response
  "Strictly validates a /v1/txn/append HTTP 200 JSON body against orig-txn and
  reconstructs Elle micro-ops while preserving original integer key types and
  mapping empty list reads [] to nil. Returns nil on any schema mismatch so
  AppendClient classifies malformed 200 responses as :info :malformed-response."
  [key-prefix orig-txn body]
  (when (and (map? body)
             (sequential? (:ops body))
             (= (count orig-txn) (count (:ops body))))
    (let [decoded
          (reduce
           (fn [acc [[f k v] rop]]
             (let [want-k (append-wire-key key-prefix k)]
               (if-not (and (map? rop)
                            (string? (:key rop))
                            (= want-k (:key rop)))
                 (reduced nil)
                 (case f
                   :r
                   (let [res (:result rop)]
                     (if (and (= "r" (:type rop))
                              (contains? rop :result)
                              (or (nil? res)
                                  (and (vector? res) (every? valid-int64? res))))
                       (conj acc [:r k (when (seq res) (mapv long res))])
                       (reduced nil)))

                   :append
                   (let [rv (:value rop)]
                     (if (and (= "append" (:type rop))
                              (contains? rop :value)
                              (valid-int64? rv)
                              (= (long rv) (long v)))
                       (conj acc [:append k (long rv)])
                       (reduced nil)))

                   (reduced nil)))))
           []
           (map vector orig-txn (:ops body)))]
      decoded)))

(defrecord AppendClient [base-url partition key-prefix timeout-ms]
  client/Client
  (open! [this test node]
    (assoc this
           :base-url (endpoint-url-for-node test node)
           :partition (long (or (:partition test) 1))
           :key-prefix (:key-prefix test)
           :timeout-ms (or (:request-timeout-ms test) 3000)))

  (setup! [_ _test] nil)

  (invoke! [_ _test op]
    (case (:f op)
      :txn
      (let [txn (:value op)
            read-only? (every? #(= :r (first %)) txn)
            payload {:partition partition
                     :ops (mapv #(elle-mop->json key-prefix %) txn)
                     :timeout_ms timeout-ms}]
        (try
          (let [{:keys [status body raw]}
                (post-json base-url "/v1/txn/append" payload timeout-ms)]
            (if (= 200 status)
              (if-let [decoded (decode-append-response key-prefix txn body)]
                (assoc op :type :ok :value decoded)
                (assoc op :type :info :error :malformed-response :malformed-body body))
              (classify-http-error op status body raw (not read-only?))))
          (catch Throwable e
            (classify-exception op e (not read-only?)))))

      (assoc op :type :fail :error [:unsupported-op (:f op)])))

  (teardown! [_ _test] nil)
  (close! [_ _test] nil))

;; ---------------------------------------------------------------------------
;; Nemeses: Phase 0 http-bridge + Phase 1 os-container (nemesis/compose)
;; ---------------------------------------------------------------------------

(defn http-bridge-nemesis
  "Phase 0 Jepsen Nemesis driving POST /v1/admin/nemesis on serve-jepsen.
  Every invoke! returns a map with explicit :ok true|false so nemesis-checker
  rejects any failed/unsupported nemesis action."
  [base-url timeout-ms seed]
  (let [step-atom (atom 0)]
    (reify nemesis/Nemesis
      (setup! [this _test]
        (let [{:keys [status body raw]}
              (post-json base-url "/v1/admin/nemesis" {:action "heal"} (max timeout-ms 10000))]
          (when-not (and (= 200 status) (true? (:ok body)))
            (throw (ex-info (str "Initial heal during http-bridge nemesis setup failed (status="
                                 status "): " (or (:error body) raw))
                            {:status status :body body :raw raw}))))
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
              (if (and (= 200 status) (true? (:ok body)))
                (assoc op :value body)
                (assoc op :value {:ok false
                                  :action action
                                  :http_status status
                                  :code (:code body)
                                  :error (or (:error body) raw (str "HTTP " status))})))
            (catch Throwable e
              (warn e "http-bridge nemesis action failed" action)
              (assoc op :value {:ok false
                                :action action
                                :error (.getMessage e)})))))

      (teardown! [_ _test]
        (try
          (let [{:keys [status body raw]}
                (post-json base-url "/v1/admin/nemesis" {:action "heal"} (max timeout-ms 10000))]
            (when-not (and (= 200 status) (true? (:ok body)))
              (warn "Teardown heal on http-bridge nemesis returned non-ok" status body raw)))
          (catch Throwable e
            (warn e "Teardown heal on http-bridge nemesis failed")))))))

(defn- resolve-leader-hostname
  "Maps a leader identifier reported by /v1/health (`leaders` map value: either
  1-based integer node ID or hostname string) to a node in (:nodes test)."
  [nodes leader-val]
  (let [node-vec (vec nodes)
        node-set (set node-vec)]
    (cond
      (and (string? leader-val) (contains? node-set leader-val))
      leader-val

      (integer? leader-val)
      (let [idx (dec (long leader-val))]
        (when (and (>= idx 0) (< idx (count node-vec)))
          (nth node-vec idx)))

      (string? leader-val)
      (try
        (let [idx (dec (Long/parseLong (str/trim leader-val)))]
          (when (and (>= idx 0) (< idx (count node-vec)))
            (nth node-vec idx)))
        (catch NumberFormatException _ nil))

      :else nil)))

(defn discover-leader-node
  "Queries /v1/health on configured endpoints to identify the live leader host
  for the requested partition (:partition test, default 1). Returns nil if no
  endpoint reports an active leader for that exact partition."
  [test]
  (let [nodes (vec (:nodes test))
        part-str (str (or (:partition test) 1))
        part-key (keyword part-str)
        timeout-ms (max 2000 (or (:request-timeout-ms test) 3000))
        urls (distinct
              (if (and (some? (:node-port test)) (pos? (:node-port test)))
                (map #(str "http://" % ":" (:node-port test)) nodes)
                [(normalize-base-url (:bridge-url test))]))]
    (some (fn [url]
            (try
              (let [{:keys [status body]} (get-json url "/v1/health" timeout-ms)
                    leaders (:leaders body)]
                (when (and (= 200 status) (map? leaders))
                  (let [candidate (if (contains? leaders part-key)
                                    (get leaders part-key)
                                    (get leaders part-str))]
                    (when (some? candidate)
                      (resolve-leader-hostname nodes candidate)))))
              (catch Throwable _ nil)))
          urls)))

(def ^:private ancestor-safe-pkill-script
  (str "anc=\" \"; pid=$$; "
       "while [ -n \"$pid\" ] && [ \"$pid\" -gt 1 ]; do "
       "anc=\"${anc}${pid} \"; "
       "pid=$(ps -o ppid= -p \"$pid\" 2>/dev/null | tr -d '[:space:]'); "
       "done; "
       "pids=$(pgrep -f -- \"$1\") || exit $?; "
       "matched=0; "
       "for p in $pids; do "
       "case \"$anc\" in *\" $p \"*) continue ;; esac; "
       "if kill -9 \"$p\" 2>/dev/null; then matched=1; fi; "
       "done; "
       "[ \"$matched\" -eq 1 ]"))

(defn kill-process-cmd-args
  "Builds process-kill command arguments for os-kill-process-nemesis that cannot
  self-match Jepsen's own SSH `sudo bash -c` wrapper process while preserving
  full POSIX ERE regex semantics:
  - For simple executable names fitting Linux TASK_COMM_LEN (<= 15 UTF-8 bytes
    with no regex metacharacters, matching `jepsen.nemesis/hammer-time`'s
    `killall`), uses exact comm matching (`pkill -9 -x <name>`).
  - For longer names, full paths, or regex patterns (e.g. `.*treedb-node`,
    `.+/treedb-controlplane`), runs `pgrep -f -- \"$1\"` and walks the ancestor
    PID chain (`$$` -> `bash` -> `sudo` -> `sshd`) so wrapper processes are
    excluded without rewriting the caller's regex."
  [proc-pattern]
  (let [p (if (some? proc-pattern) (str proc-pattern) "")]
    (cond
      (str/blank? p)
      (throw (ex-info "os-container --process-name must be non-blank"
                      {:process-name proc-pattern}))

      (and (re-matches #"[A-Za-z0-9_-]+" p)
           (<= (count (.getBytes p "UTF-8")) 15))
      [:pkill :-9 :-x p]

      :else
      [:sh :-c ancestor-safe-pkill-script "_" p])))

(defn os-kill-process-nemesis
  "Phase 1 OS-level SIGKILL nemesis for standalone treedb-cluster containers.
  - Fails closed if `pkill` exits non-zero (never masks missing process via `|| true`).
  - Avoids `pkill -f` self-killing Jepsen's SSH `bash -c` wrapper.
  - For :kill-leader, queries /v1/health to target the actual leader and fails
    honestly rather than killing a random follower if no leader is identifiable.
  - On :restart-node with no tracked killed nodes, returns a clean no-op instead
    of restarting healthy nodes."
  [proc-pattern restart-cmd]
  (let [killed-atom (atom #{})
        kill-args (kill-process-cmd-args proc-pattern)
        kill-desc (if (= :pkill (first kill-args))
                    (str/join " " (map #(if (keyword? %) (name %) (str %)) kill-args))
                    (str "pgrep/kill -9 -f " (pr-str proc-pattern)))]
    (reify nemesis/Nemesis
      (setup! [this _test] this)
      (invoke! [_ test op]
        (let [nodes (vec (:nodes test))]
          (case (:f op)
            :kill-node
            (if (empty? nodes)
              (assoc op :value {:ok false :error "kill-node failed: no cluster nodes configured"})
              (let [target (rand-nth nodes)]
                (swap! killed-atom conj target)
                (try
                  (c/on-nodes test [target]
                              (fn [_ _]
                                (c/su (apply c/exec kill-args))))
                  (assoc op :value {:ok true :action "kill-node" :killed target})
                  (catch Throwable e
                    (assoc op :value {:ok false
                                      :action "kill-node"
                                      :target target
                                      :error (str kill-desc " failed on " target ": " (.getMessage e))})))))

            :kill-leader
            (if-let [leader-node (discover-leader-node test)]
              (do
                (swap! killed-atom conj leader-node)
                (try
                  (c/on-nodes test [leader-node]
                              (fn [_ _]
                                (c/su (apply c/exec kill-args))))
                  (assoc op :value {:ok true :action "kill-leader" :killed leader-node})
                  (catch Throwable e
                    (assoc op :value {:ok false
                                      :action "kill-leader"
                                      :target leader-node
                                      :error (str kill-desc " failed on leader " leader-node ": " (.getMessage e))}))))
              (assoc op :value {:ok false
                                :action "kill-leader"
                                :error "kill-leader failed: unable to identify active leader from /v1/health"}))

            :restart-node
            (let [targets (vec (sort @killed-atom))]
              (cond
                (empty? targets)
                (assoc op :value {:ok true :action "restart-node" :restarted []})

                (str/blank? restart-cmd)
                (assoc op :value {:ok false
                                  :action "restart-node"
                                  :targets targets
                                  :error "restart-node failed: --restart-cmd must be configured to restart killed nodes"})

                :else
                (try
                  (c/on-nodes test targets
                              (fn [_ _]
                                (c/su (c/exec :sh :-c restart-cmd))))
                  (reset! killed-atom #{})
                  (assoc op :value {:ok true :action "restart-node" :restarted targets})
                  (catch Throwable e
                    (assoc op :value {:ok false
                                      :action "restart-node"
                                      :targets targets
                                      :error (str "restart-cmd failed: " (.getMessage e))})))))

            (assoc op :value {:ok false :error (str "unsupported OS kill nemesis op: " (pr-str (:f op)))}))))
      (teardown! [_ test]
        (let [targets (vec (sort @killed-atom))]
          (when (and (seq targets) (not (str/blank? restart-cmd)))
            (try
              (c/on-nodes test targets
                          (fn [_ _]
                            (c/su (c/exec :sh :-c restart-cmd))))
              (reset! killed-atom #{})
              (catch Throwable e
                (warn e "os-kill-process-nemesis teardown restart-cmd failed for targets" targets))))
          nil)))))

(defn build-os-container-nemesis
  "Composes all requested Phase 1 OS-level nemeses via jepsen.nemesis/compose so
  multi-fault schedules execute every requested fault type cleanly."
  [faults proc-pattern restart-cmd]
  (let [fault-set (set faults)
        kill-nem (when (or (contains? fault-set :kill-node)
                           (contains? fault-set :kill-leader))
                   (os-kill-process-nemesis proc-pattern restart-cmd))
        entries (cond-> {}
                  (contains? fault-set :partition-majorities-ring)
                  (assoc {:start-partition-ring :start
                          :stop-partition-ring  :stop}
                         (nemesis/partition-majorities-ring))

                  (contains? fault-set :partition-halves)
                  (assoc {:start-partition-halves :start
                          :stop-partition-halves  :stop}
                         (nemesis/partition-random-halves))

                  (contains? fault-set :partition-one)
                  (assoc {:start-partition-one :start
                          :stop-partition-one  :stop}
                         (nemesis/partition-random-node))

                  (contains? fault-set :pause-node)
                  (assoc {:start-pause :start
                          :stop-pause  :stop}
                         (nemesis/hammer-time proc-pattern))

                  (some? kill-nem)
                  (assoc #{:kill-node :kill-leader :restart-node} kill-nem)

                  (contains? fault-set :clock)
                  (assoc {:bump-clock   :bump
                          :strobe-clock :strobe
                          :reset-clock  :reset}
                         (nt/clock-nemesis)))]
    (if (empty? entries)
      nemesis/noop
      (nemesis/compose entries))))

(defn parse-faults
  "Parses and strictly validates requested fault names for nemesis-mode."
  [nem-mode raw]
  (let [s (str/lower-case (str/trim (or raw "partition-majorities-ring")))
        faults (cond
                 (or (= nem-mode :none) (str/blank? s) (= s "none"))
                 []

                 (= s "all")
                 (case nem-mode
                   :http-bridge  [:partition-majorities-ring :partition-one :partition-halves
                                  :kill-node :kill-leader :pause-node]
                   :os-container [:partition-majorities-ring :partition-halves :partition-one
                                  :pause-node :kill-node :kill-leader :clock]
                   [])

                 :else
                 (->> (str/split s #",")
                      (map str/trim)
                      (remove str/blank?)
                      (mapv keyword)))
        allowed (case nem-mode
                  :http-bridge  http-bridge-supported-faults
                  :os-container os-container-supported-faults
                  :none         #{}
                  #{})
        unsupported (remove allowed faults)]
    (when (seq unsupported)
      (throw (ex-info (str "Unsupported --nemesis fault(s) for --nemesis-mode "
                           (name nem-mode) ": " (str/join ", " (map name unsupported))
                           " (allowed: " (str/join ", " (sort (map name allowed))) ")")
                      {:nemesis-mode nem-mode
                       :unsupported (vec unsupported)
                       :allowed (sort allowed)})))
    faults))

(defn- os-fault-ops
  "Returns [start-op stop-op] for a single os-container fault."
  [nodes fault]
  (let [node-vec (vec nodes)]
    (case fault
      :partition-majorities-ring [{:type :info :f :start-partition-ring}
                                  {:type :info :f :stop-partition-ring}]
      :partition-halves          [{:type :info :f :start-partition-halves}
                                  {:type :info :f :stop-partition-halves}]
      :partition-one             [{:type :info :f :start-partition-one}
                                  {:type :info :f :stop-partition-one}]
      :pause-node                [{:type :info :f :start-pause}
                                  {:type :info :f :stop-pause}]
      :kill-node                 [{:type :info :f :kill-node}
                                  {:type :info :f :restart-node}]
      :kill-leader               [{:type :info :f :kill-leader}
                                  {:type :info :f :restart-node}]
      :clock                     [(fn [test _]
                                    (let [ns (vec (:nodes test))]
                                      {:type :info
                                       :f :bump-clock
                                       :value {(rand-nth ns) 250}}))
                                  {:type :info :f :reset-clock :value node-vec}]
      (throw (ex-info (str "Unsupported os-container fault: " (pr-str fault)) {:fault fault})))))

(def ^:private os-stop-fs
  #{:stop-partition-ring
    :stop-partition-halves
    :stop-partition-one
    :stop-pause
    :restart-node
    :reset-clock
    :stop
    :heal})

(defn- nemesis-generator [mode nodes faults interval-sec]
  (let [interval (max 1 (long (or interval-sec 3)))
        warmup (min interval 1)]
    (if (or (= mode :none) (empty? faults))
      nil
      (case mode
        :http-bridge
        (cons (gen/sleep warmup)
              (cycle
               (mapcat (fn [fault]
                         [{:type :info :f fault}
                          (gen/sleep interval)
                          {:type :info :f :heal}
                          (gen/sleep interval)])
                       faults)))

        :os-container
        (cons (gen/sleep warmup)
              (cycle
               (mapcat (fn [fault]
                         (let [[start-op stop-op] (os-fault-ops nodes fault)]
                           [start-op
                            (gen/sleep interval)
                            stop-op
                            (gen/sleep interval)]))
                       faults)))

        nil))))

(defn- nemesis-final-stops [mode nodes faults]
  (when (and (not= mode :none) (seq faults))
    (case mode
      :http-bridge
      [{:type :info :f :heal}]

      :os-container
      (vec (distinct (map #(second (os-fault-ops nodes %)) faults)))

      nil)))

;; ---------------------------------------------------------------------------
;; Nemesis Execution Integrity Checker (Fail-Closed on Rejected/Failed Faults)
;; ---------------------------------------------------------------------------

(defn- nemesis-error-value?
  "Returns true if a nemesis event :value represents a rejected/failed action."
  [v]
  (cond
    (map? v)
    (or (false? (:ok v))
        (some? (:error v))
        (and (some? (:http_status v)) (not= 200 (:http_status v))))

    (and (vector? v) (= :ignored (first v)))
    true

    :else false))

(defn- nemesis-op-error?
  "Returns true if a nemesis event indicates failure either via top-level
  :error/:exception fields (how Jepsen records exceptions thrown inside
  nemesis/invoke!) or via an error-bearing :value payload."
  [op]
  (boolean
   (or (some? (:error op))
       (some? (:exception op))
       (nemesis-error-value? (:value op)))))

(def ^:private os-start-f->fault
  {:start-partition-ring   :partition-majorities-ring
   :start-partition-halves :partition-halves
   :start-partition-one    :partition-one
   :start-pause            :pause-node
   :kill-node              :kill-node
   :kill-leader            :kill-leader
   :bump-clock             :clock})

(defn- canonical-fault-name [nem-mode op]
  (case nem-mode
    :http-bridge
    (let [executed (:executed_action (:value op))]
      (if (and (some? executed) (not (str/blank? (str executed))))
        (keyword (str/lower-case (str/trim (str executed))))
        (:f op)))

    :os-container
    (let [f (:f op)]
      (get os-start-f->fault f f))

    (:f op)))

(defn nemesis-checker
  "Verifies that every invoked nemesis action actually succeeded (zero HTTP/OS
  rejections, exceptions, or errors), every requested disruptive fault type was
  actually executed and succeeded at least once (counting :executed_action in
  http-bridge mode so fallbacks like kill-node-fallback never satisfy
  kill-leader), and final heal/recovery succeeded."
  [nem-mode faults]
  (let [requested (vec (distinct faults))]
    (reify checker/Checker
      (check [_ _test history _opts]
        (let [nem-events (filterv #(= :nemesis (:process %)) history)]
          (if (or (= nem-mode :none) (empty? requested))
            {:valid? true
             :mode nem-mode
             :events (count nem-events)}
            (let [error-events (->> nem-events
                                    (filter nemesis-op-error?)
                                    (mapv (fn [op]
                                            (cond-> {:index (:index op)
                                                     :f (:f op)
                                                     :value (:value op)}
                                              (some? (:error op))
                                              (assoc :error (:error op))

                                              (some? (:exception op))
                                              (assoc :exception (str (:exception op)))))))
                  completions (case nem-mode
                                :http-bridge (filterv #(or (map? (:value %)) (nemesis-op-error? %)) nem-events)
                                (vec (take-nth 2 (rest nem-events))))
                  stop-fn (case nem-mode
                            :http-bridge #(contains? #{:heal :stop} (:f %))
                            #(contains? os-stop-fs (:f %)))
                  fault-completions (filterv #(not (stop-fn %)) completions)
                  heal-completions (filterv stop-fn completions)
                  ok-faults (filterv (fn [op]
                                       (and (not (nemesis-op-error? op))
                                            (if (= nem-mode :http-bridge)
                                              (true? (:ok (:value op)))
                                              true)))
                                     fault-completions)
                  observed-faults (into #{} (map #(canonical-fault-name nem-mode %) ok-faults))
                  missing-faults (vec (remove observed-faults requested))
                  ok-heals (filterv (fn [op]
                                      (and (not (nemesis-op-error? op))
                                           (if (= nem-mode :http-bridge)
                                             (true? (:ok (:value op)))
                                             true)))
                                    heal-completions)
                  last-heal (last heal-completions)
                  final-heal-ok? (boolean
                                  (and (some? last-heal)
                                       (not (nemesis-op-error? last-heal))
                                       (if (= nem-mode :http-bridge)
                                         (true? (:ok (:value last-heal)))
                                         true)))
                  s3-requested? (and (= nem-mode :http-bridge)
                                     (contains? (set requested) :s3-fault))
                  s3-windows (when s3-requested?
                               (filterv (fn [op]
                                          (let [v (:value op)]
                                            (and (map? v)
                                                 (number? (:s3_requests_during_fault v))
                                                 (number? (:s3_faults_injected v)))))
                                        completions))
                  s3-total-reqs (when s3-requested?
                                  (reduce + 0 (map #(long (:s3_requests_during_fault (:value %))) s3-windows)))
                  s3-total-injected (when s3-requested?
                                      (reduce + 0 (map #(long (:s3_faults_injected (:value %))) s3-windows)))
                  s3-exercised? (boolean
                                 (and s3-requested?
                                      (some (fn [op]
                                              (let [v (:value op)]
                                                (and (pos? (long (:s3_requests_during_fault v)))
                                                     (pos? (long (:s3_faults_injected v))))))
                                            s3-windows)))
                  errors (cond-> []
                           (seq error-events)
                           (conj {:reason :nemesis-action-failed
                                  :count (count error-events)
                                  :events error-events})

                           (zero? (count ok-faults))
                           (conj {:reason :zero-successful-fault-injections
                                  :faults-requested requested
                                  :completions (count completions)})

                           (seq missing-faults)
                           (conj {:reason :missing-fault-coverage
                                  :missing-faults missing-faults
                                  :observed-faults (vec (sort observed-faults))})

                           (and s3-requested? (not s3-exercised?))
                           (conj {:reason :s3-fault-unexercised
                                  :s3-windows (count s3-windows)
                                  :s3-requests-during-fault s3-total-reqs
                                  :s3-faults-injected s3-total-injected})

                           (not final-heal-ok?)
                           (conj {:reason :final-heal-failed
                                  :last-heal last-heal}))]
              (cond-> {:valid? (empty? errors)
                       :mode nem-mode
                       :faults-requested requested
                       :observed-faults (vec (sort observed-faults))
                       :missing-faults missing-faults
                       :nemesis-events (count nem-events)
                       :successful-faults (count ok-faults)
                       :successful-heals (count ok-heals)
                       :final-heal-ok? final-heal-ok?
                       :errors errors}
                s3-requested?
                (assoc :s3-requests-during-fault s3-total-reqs
                       :s3-faults-injected s3-total-injected)))))))))

(defn protocol-checker
  "Fails verification if any client operation observed a malformed HTTP 200
  response (:error :malformed-response), preserving :info semantics for
  potentially committed mutations while ensuring protocol defects cannot
  silently produce a passing verification run."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [bad (->> history
                     (filter #(= :malformed-response (:error %)))
                     (mapv (fn [op]
                             (select-keys op [:index :process :type :f :error :malformed-body]))))]
        {:valid? (empty? bad)
         :malformed-response-count (count bad)
         :samples (vec (take 5 bad))}))))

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
        ops-per-key (max 12 (* grp-size 12))
        mk-gen (fn []
                 (independent/concurrent-generator
                  grp-size
                  (range)
                  (fn [k]
                    (->> (register-op-gen k)
                         (gen/limit ops-per-key)))))]
    {:client (->RegisterClient nil nil nil nil)
     :generator (mk-gen)
     :final-generator (mk-gen)
     :checker (independent/checker
               (checker/compose
                {:linearizable (checker/linearizable
                                {:model (model/cas-register absent-sentinel)
                                 :algorithm :linear})
                 :timeline (timeline/html)}))}))

(defn- append-workload [opts]
  (let [model-kw (keyword (or (:consistency-model opts) "strict-serializable"))
        kc (max 1 (long (or (:key-count opts) 4)))
        post-val (atom 1000000)
        w (append/test {:key-count kc
                        :min-txn-length 1
                        :max-txn-length (or (:max-txn-length opts) 4)
                        :max-writes-per-key (or (:max-writes-per-key opts) 32)
                        :consistency-models [model-kw]})]
    {:client (->AppendClient nil nil nil nil)
     :generator (:generator w)
     :final-generator (fn [_ _]
                        (let [k1 (rand-int kc)
                              k2 (rand-int kc)
                              v (swap! post-val inc)]
                          {:type :invoke
                           :f :txn
                           :value [[:r k1 nil] [:append k2 v]]}))
     :checker (:checker w)}))

;; ---------------------------------------------------------------------------
;; Test Assembly & CLI
;; ---------------------------------------------------------------------------

(defn configure-store-dir!
  "Overrides jepsen.store/base-dir when either cli-store-dir or the
  JEPSEN_STORE_DIR environment variable is non-blank (CLI flag takes
  precedence). Returns the configured absolute path or nil when unchanged."
  [cli-store-dir]
  (let [raw (if-not (str/blank? cli-store-dir)
              cli-store-dir
              (System/getenv "JEPSEN_STORE_DIR"))]
    (when-not (str/blank? raw)
      (let [abs-dir (.getAbsolutePath (.getCanonicalFile (File. (str/trim raw))))]
        (alter-var-root #'store/base-dir (constantly abs-dir))
        abs-dir))))

(defn- extract-store-dir-arg
  "Extracts --store-dir DIR or --store-dir=DIR from raw CLI args before
  jepsen.cli/run! starts logging or creating store directories."
  [args]
  (loop [xs (seq args)]
    (when xs
      (let [[a b & more] xs]
        (cond
          (= a "--store-dir") (when (and (some? b) (not (str/starts-with? b "-"))) b)
          (str/starts-with? a "--store-dir=") (subs a (count "--store-dir="))
          :else (recur (next xs)))))))

(defn treedb-test
  "Constructs a complete Jepsen test map for either Phase 0 (http-bridge) or
  Phase 1 (os-container) verification."
  [opts]
  (configure-store-dir! (:store-dir opts))
  (let [workload-kw (keyword (str/lower-case (or (:workload opts) "register")))
        nem-mode (keyword (str/lower-case (or (:nemesis-mode opts) "http-bridge")))
        timeout-ms (or (:request-timeout-ms opts) 3000)
        raw-nem (str/lower-case (str/trim (or (:nemesis opts) "partition-majorities-ring")))
        faults (if (and (= nem-mode :http-bridge)
                        (= raw-nem "all")
                        (not (:skip-preflight opts)))
                 (resolve-http-bridge-all-faults (:bridge-url opts) timeout-ms)
                 (parse-faults nem-mode (:nemesis opts)))
        _ (when (and (= nem-mode :http-bridge) (not (:skip-preflight opts)))
            (validate-http-bridge-capabilities! (:bridge-url opts) workload-kw faults timeout-ms opts))
        key-prefix (if (str/blank? (:key-prefix opts))
                     (generate-run-namespace)
                     (str/trim (:key-prefix opts)))
        workload (case workload-kw
                   :register (register-workload opts)
                   :append   (append-workload opts)
                   (throw (ex-info (str "Unknown --workload: " workload-kw)
                                   {:workload workload-kw})))
        rate (max 1 (long (or (:rate opts) 20)))
        time-limit (max 5 (long (or (:time-limit opts) 15)))
        nem-interval (max 1 (long (or (:nemesis-interval opts) 3)))
        nodes (if (seq (:nodes opts))
                (:nodes opts)
                ["n1" "n2" "n3"])
        _ (when (= nem-mode :os-container)
            (let [fset (set faults)
                  ncount (count nodes)]
              (when (and (contains? fset :partition-majorities-ring) (< ncount 3))
                (throw (ex-info (str "OS-container fault :partition-majorities-ring requires at least 3 nodes (got " ncount ")")
                                {:nemesis-mode nem-mode :fault :partition-majorities-ring :nodes nodes})))
              (when (and (or (contains? fset :partition-one)
                             (contains? fset :partition-halves))
                         (< ncount 2))
                (throw (ex-info (str "OS-container partition fault requires at least 2 nodes (got " ncount ")")
                                {:nemesis-mode nem-mode :faults faults :nodes nodes})))
              (when (and (or (contains? fset :kill-node)
                             (contains? fset :kill-leader))
                         (str/blank? (:restart-cmd opts)))
                (throw (ex-info "OS-container kill faults (:kill-node / :kill-leader) require a non-blank --restart-cmd"
                                {:nemesis-mode nem-mode :faults faults})))))
        nem-impl (if (empty? faults)
                   nemesis/noop
                   (case nem-mode
                     :none nemesis/noop
                     :http-bridge (http-bridge-nemesis (:bridge-url opts)
                                                       timeout-ms
                                                       (or (:seed opts) 42))
                     :os-container (build-os-container-nemesis faults
                                                               (or (:process-name opts) "treedb-cluster")
                                                               (:restart-cmd opts))
                     (throw (ex-info (str "Unknown --nemesis-mode: " nem-mode)
                                     {:nemesis-mode nem-mode}))))
        nem-gen (nemesis-generator nem-mode nodes faults nem-interval)
        stop-ops (nemesis-final-stops nem-mode nodes faults)
        main-gen (->> (:generator workload)
                      (gen/stagger (/ 1 rate))
                      (gen/nemesis nem-gen)
                      (gen/time-limit time-limit))
        post-heal-gen (->> (or (:final-generator workload) (:generator workload))
                           (gen/stagger (/ 1 rate))
                           (gen/time-limit 2))
        full-gen (if (seq stop-ops)
                   (gen/phases main-gen
                               (gen/log "Healing nemesis and letting cluster recover")
                               (gen/nemesis stop-ops)
                               (gen/sleep 1)
                               (gen/log "Running post-heal verification workload")
                               (gen/clients post-heal-gen))
                   main-gen)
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
            :key-prefix key-prefix
            :client (:client workload)
            :nemesis nem-impl
            :generator full-gen
            :checker (checker/compose
                      {:workload (:checker workload)
                       :nemesis (nemesis-checker nem-mode faults)
                       :protocol (protocol-checker)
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
   [nil "--nemesis FAULTS" "Comma-separated disruptive faults (http-bridge: partition-majorities-ring,partition-one,partition-halves,kill-leader,kill-node,pause-node,s3-fault,all,none; os-container: partition-majorities-ring,partition-halves,partition-one,pause-node,kill-node,kill-leader,clock,all,none)"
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
   [nil "--key-prefix PREFIX" "Optional explicit key namespace prefix (default: unique auto-generated prefix per test run)"
    :default ""]
   [nil "--skip-preflight" "Skip upfront /v1/health capability preflight (for testing runtime nemesis-checker failure paths)"
    :default false]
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
   [nil "--store-dir DIR" "Base directory for Jepsen store/ reports (overrides JEPSEN_STORE_DIR env var)"
    :default ""]
   [nil "--restart-cmd CMD" "Shell command to restart killed process in os-container mode"
    :default ""]])

(defn -main [& args]
  (configure-store-dir! (extract-store-dir-arg args))
  (cli/run! (merge (cli/single-test-cmd {:test-fn treedb-test
                                         :opt-spec cli-opts})
                   (cli/serve-cmd))
            args))
