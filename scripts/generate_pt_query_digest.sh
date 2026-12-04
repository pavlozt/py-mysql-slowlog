#!/usr/bin/env bash
#
# Part of test suite
#
# original script from https://github.com/percona/percona-toolkit/blob/3.x/bin/pt-query-digest
#  or
# wget https://percona.com/get/pt-query-digest
#
# Usage: ./pt-query-digest.sh [--overwrite]
#   --overwrite  Replace existing output files. By default, existing results are skipped.
#
set -euo pipefail

overwrite=false

while (($# > 0)); do
    case "$1" in
        --overwrite)
            overwrite=true
            ;;
        -h|--help)
            sed -n '2,9p' "$0"
            exit 0
            ;;
        *)
            echo "error: unknown option: $1" >&2
            echo "Usage: $0 [--overwrite]" >&2
            exit 1
            ;;
    esac
    shift
done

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

    if [[ "$overwrite" == false ]] &&
        { [[ -e "${output_file}.txt" ]] || [[ -e "${output_file}.json" ]]; }; then
        echo "Skipping $relative_path (output already exists)"
        continue
    fi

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
