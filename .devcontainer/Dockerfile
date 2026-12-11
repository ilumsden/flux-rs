FROM fluxrm/flux-core:el10-v0.89.0

# The Flux EL10 image provides the non-root fluxuser account.
USER root

# Certificates mounted through devcontainer.json are only available after the
# image has built. Copy them into EL's trust anchors and extract the trust
# store before contacting package repositories during the build.
COPY .devcontainer/certs/ /etc/pki/ca-trust/source/anchors/
RUN update-ca-trust extract

# Install development dependencies and AI coding CLIs using the EL package
# manager.  Keep these in the image so they are immediately available in every
# container, rather than installing them separately for each workspace.
RUN dnf install -y clang-devel curl nodejs npm python3-pip sudo && \
    npm install --global @anthropic-ai/claude-code @openai/codex @opencode/cli && \
    npm cache clean --force && \
    dnf clean all && \
    rm -rf /var/cache/dnf

# Assuming installing to /usr/local
ENV LD_LIBRARY_PATH=/usr/local/lib

# Install Rust to a system location via rustup
ENV RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/usr/local/cargo \
    PATH=/usr/local/cargo/bin:$PATH

RUN mkdir -p ${RUSTUP_HOME} ${CARGO_HOME} && \
    chown -R fluxuser:fluxuser ${RUSTUP_HOME} ${CARGO_HOME} && \
    echo 'fluxuser ALL=(ALL) NOPASSWD: ALL' > /etc/sudoers.d/fluxuser && \
    chmod 0440 /etc/sudoers.d/fluxuser

USER fluxuser

RUN echo '[ -f /usr/local/rustup/.postcreate-ok ] || echo -e "\033[1;31m⚠ postCreate.sh failed or has not finished — see: cat /tmp/postcreate.log\033[0m"' >> /home/fluxuser/.bashrc
