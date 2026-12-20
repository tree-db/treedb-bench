# Multi-target Dockerfile for TreeDB official jepsen-io/jepsen verification:
#   - target=control : Clojure/Leiningen Jepsen control node (Knossos + Elle)
#   - target=os-node : Phase 1 Debian container node with iptables/tc/SSH/procps
#                      ready for real OS/container nemeses against treedb-cluster.

FROM clojure:temurin-21-lein AS control

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
      ca-certificates \
      curl \
      git \
      gnuplot \
      graphviz \
      openssh-client \
      procps && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /jepsen

# Pre-fetch Clojars/Maven dependencies into /root/.m2 so container starts stay fast.
COPY project.clj /jepsen/project.clj
RUN lein deps

COPY src /jepsen/src
COPY resources /jepsen/resources
COPY fixtures /jepsen/fixtures

ENTRYPOINT ["lein", "run"]

# Phase 1 OS-level container node ready for real iptables/tc/SIGKILL/clock nemeses.
FROM debian:bookworm-slim AS os-node

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
      ca-certificates \
      curl \
      iproute2 \
      iptables \
      iputils-ping \
      openssh-server \
      procps \
      psmisc \
      sudo && \
    rm -rf /var/lib/apt/lists/* && \
    mkdir -p /var/run/sshd /root/.ssh && \
    echo 'root:root' | chpasswd && \
    sed -i 's/#PermitRootLogin prohibit-password/PermitRootLogin yes/' /etc/ssh/sshd_config && \
    sed -i 's/#PasswordAuthentication yes/PasswordAuthentication yes/' /etc/ssh/sshd_config

EXPOSE 22 18080

CMD ["/usr/sbin/sshd", "-D"]
