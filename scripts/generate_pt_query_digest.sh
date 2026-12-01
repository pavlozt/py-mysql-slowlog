#!/usr/bin/env bash
#
# Part of test suite
#
# original script from https://github.com/percona/percona-toolkit/blob/3.x/bin/pt-query-digest
#  or
# wget https://percona.com/get/pt-query-digest
#
#
set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "$script_dir/.." && pwd)"
input_dir="$repo_root/tests/integration/data"
output_dir="$repo_root/tests/integration/pt-query-digest"

command -v pt-query-digest >/dev/null 2>&1 || {
    echo "error: pt-query-digest is required (install Percona Toolkit)" >&2
    exit 1
}

command -v gzip >/dev/null 2>&1 || {
    echo "error: gzip is required" >&2
    exit 1
}

[[ -d "$input_dir" ]] || {
    echo "error: input directory not found: $input_dir" >&2
    exit 1
}

mkdir -p "$output_dir"

while IFS= read -r -d '' input_file; do
    relative_path="${input_file#"$input_dir"/}"
    output_file="$output_dir/$relative_path"
    mkdir -p "$(dirname -- "$output_file")"

    echo "Processing $relative_path"

    if [[ "$input_file" == *.gz ]]; then
        gzip -d -- "$input_file"
        relative_path="${relative_path%.gz}"
    fi

    (
        cd -- "$input_dir"
        pt-query-digest "$relative_path"
    ) > "${output_file}.txt"

    (
        cd -- "$input_dir"
        pt-query-digest "$relative_path" --output json-anon
    ) > "${output_file}.json"

    if [[ "$input_file" == *.gz ]]; then
        gzip -- "$input_dir/$relative_path"
    fi
done < <(find "$input_dir" -type f -print0)
