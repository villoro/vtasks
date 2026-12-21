#!/usr/bin/env bash
# Load the agent credentials from the OS keyring (service `lightdash-agent`) into the environment, without printing them.
# Use it with `source`, then run cli.sh, preview.sh or screenshot.py:
#
#   source scripts/lightdash/env.sh
#
# Sets LIGHTDASH_URL, LIGHTDASH_PROJECT, LIGHTDASH_API_KEY, MOTHERDUCK_TOKEN, LIGHTDASH_EMAIL and LIGHTDASH_PASSWORD.
# Missing entries are reported: see "Credentials on a new machine" in vtasks/vdbt/lightdash/README.md.
export LIGHTDASH_URL="${LIGHTDASH_URL:-http://vnas:5011}"
export LIGHTDASH_PROJECT="${LIGHTDASH_PROJECT:-1795eee3-8eaa-431b-b230-e46dcdf763d1}"

_ld_get() {
    uv run --quiet --with keyring python -c "import keyring,sys; print(keyring.get_password('lightdash-agent', sys.argv[1]) or '', end='')" "$1"
}
for _pair in api_key:LIGHTDASH_API_KEY motherduck_token:MOTHERDUCK_TOKEN email:LIGHTDASH_EMAIL password:LIGHTDASH_PASSWORD; do
    _value="$(_ld_get "${_pair%%:*}")"
    if [[ -z "$_value" ]]; then
        echo "keyring: lightdash-agent/${_pair%%:*} is missing" >&2
    else
        export "${_pair##*:}=$_value"
    fi
done
unset -f _ld_get
unset _pair _value
