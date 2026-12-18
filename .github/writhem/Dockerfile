# WritheM image: hbbs and hbbr built natively on ubuntu-24.04 by .github/workflows/writhem.yaml.
# Same layout as upstream's docker-classic image (binaries in /usr/bin, data in /root), so the
# deployments only name the binary to run: command: ["hbbs"] / ["hbbr"].
FROM ubuntu:24.04
RUN apt-get update \
 && apt-get install -y --no-install-recommends libssl3t64 ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY hbbs hbbr /usr/bin/
WORKDIR /root
ENV HOME=/root
