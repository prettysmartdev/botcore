#!/bin/sh
# Copies what botcore is built from, as it is in the working tree, and gives the copy one
# more migration. So there are two builds of botcore of which one has newer tables, and an
# upgrade with a migration can be tried as it will be, from the old build to the new one.
#
# Usage: next-tables.sh DIRECTORY, which must not be there yet
set -eu
to=$1
root=$(cd "$(dirname "$0")/.." && pwd)
version_in=server/internal/data/model/schema.go
migrations=server/internal/data/schema/migrations
mkdir -p "$to"
to=$(cd "$to" && pwd)

cd "$root"
git ls-files -z --cached --others --exclude-standard -- LICENSE Makefile Dockerfile .dockerignore proto sdk server |
	tar --create --null --files-from=- | tar --extract --directory "$to"

cd "$to"
version=$(sed -n 's/^const SchemaVersion = \([0-9][0-9]*\)$/\1/p' $version_in)
if [ -z "$version" ]; then
	echo "next-tables.sh: $version_in doesn't say its version as it did. Change this script" >&2
	exit 1
fi
next=$((version + 1))
sed "s/^const SchemaVersion = $version\$/const SchemaVersion = $next/" $version_in > schema.go.new
mv schema.go.new $version_in
for database in postgres sqlite; do
	if [ ! -d $migrations/$database ] || ls $migrations/$database/*"$next"_*.sql >/dev/null 2>&1; then
		echo "next-tables.sh: the migrations are not where they were. Change this script" >&2
		exit 1
	fi
	echo "ALTER TABLE turns ADD COLUMN e2e integer NOT NULL DEFAULT 0;" > "$migrations/$database/$(printf %04d $next)_e2e.sql"
done
echo "$next"
