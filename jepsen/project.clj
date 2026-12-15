(defproject treedb-jepsen "0.1.0-SNAPSHOT"
  :description "Official jepsen-io/jepsen (Knossos + Elle) verification suite and offline EDN cross-verifier for TreeDB clusterbench & treedb-cluster"
  :url "https://github.com/tree-db/treedb-bench"
  :license {:name "Apache-2.0"
            :url "https://www.apache.org/licenses/LICENSE-2.0"}
  :dependencies [[org.clojure/clojure "1.11.4"]
                 [org.clojure/tools.cli "1.1.230"]
                 [org.clojure/tools.logging "1.3.0"]
                 [jepsen "0.3.8"]
                 [knossos "0.3.12"]
                 [elle "0.2.2"]
                 [clj-http "3.13.0"]
                 [cheshire "5.13.0"]]
  :main jepsen.treedb
  :jvm-opts ["-Djava.awt.headless=true" "-Xmx2g" "-server"]
  :repl-options {:init-ns jepsen.treedb})
