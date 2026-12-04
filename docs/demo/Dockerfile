# Recording image for the README demo: VHS plus the tools the demo script uses.
FROM ghcr.io/charmbracelet/vhs:v2.0.0
RUN apt-get update && apt-get install -y --no-install-recommends curl jq && rm -rf /var/lib/apt/lists/*
COPY --from=docker:29-cli /usr/local/bin/docker /usr/local/bin/docker
