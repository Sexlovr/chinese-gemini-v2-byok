# Hugging Face Space — clones go-dev-mode branch and runs pre-compiled binary.
# Binary includes: Chrome 146 TLS + cookie persistence + CF Worker proxy + retry.
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    git ca-certificates curl python3 \
    && rm -rf /var/lib/apt/lists/*

RUN useradd -m -u 1000 user
WORKDIR /app
RUN chown -R user:user /app
USER user

ENV HOME=/home/user \
    REPO=Sexlovr/chinese-gemini \
    REPO_BRANCH=go-advanced \
    PORT=7860

EXPOSE 7860

CMD ["sh","-c","set -e; : \"${GIT_PAT:?Set GIT_PAT in the Space secrets}\"; if [ ! -d app/.git ]; then git clone --depth 1 --branch \"${REPO_BRANCH}\" \"https://x-access-token:${GIT_PAT}@github.com/${REPO}.git\" app && git -C app remote set-url origin \"https://github.com/${REPO}.git\"; else git -C app pull --ff-only || true; fi; cd app && chmod +x ./app && exec sh entrypoint.hf.sh"]