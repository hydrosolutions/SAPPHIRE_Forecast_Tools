#!/bin/sh

# Give uv's Git subprocess read access to the private SDK for this command.
set -eu
if [ -n "${RECAP_GITHUB_TOKEN:-}" ]; then
    recap_auth=$(printf 'x-access-token:%s' "$RECAP_GITHUB_TOKEN" | base64 | tr -d '\n')
    export GIT_CONFIG_COUNT=1
    export GIT_CONFIG_KEY_0=http.https://github.com/hydrosolutions/recap-dg-client.git.extraHeader
    export GIT_CONFIG_VALUE_0="Authorization: Basic $recap_auth"
    unset RECAP_GITHUB_TOKEN recap_auth
fi
exec "$@"
