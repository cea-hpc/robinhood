#!/bin/bash

dir=$(dirname $(readlink -m $0))

function check_file
{
	git diff --cached --format=email -- "$1" |
		$dir/checkpatch.pl --patch --no-tree -q -
}

# Hooks run from the top of the work tree, but the status block of the
# commit message (when committing from a subdirectory) lists paths relative
# to the caller's directory: take the staged paths from git instead.
while IFS= read -r f; do
	check_file "$f"
done < <(git diff --cached --name-only)

exit 0
