#!/usr/bin/env bash
# The statement log of a WordPress run (run.sh: statements.sql) as the fixture
# the test suite replays, tests/fixtures/wordpress_core_queries.sql.
#
#   tests/conformance/apps/wordpress/corpus.sh <statements.sql> <versions.txt> \
#       > tests/fixtures/wordpress_core_queries.sql
#
# Every distinct statement is kept once, in the order WordPress first sent it,
# and is replayed in that order against MySQL itself (the image pinned below):
# what MySQL answers is what the fixture expects.
#   ok:N  MySQL ran it and returned or affected N rows
#   ok    as ok:N, for a statement whose row count depends on the clock
#   err   MySQL refused it too
# The entries this server does not yet answer as MySQL does are then marked
# `gap` (MySQL runs it) or `gaperr` (MySQL refuses it) by
#   WORDPRESS_CORPUS_MARK=1 cargo test --test mysql_wordpress_corpus
# which changes the marks only: what MySQL answered stays on every line.
#
# Needs: docker.
set -euo pipefail

STATEMENTS=${1:?usage: corpus.sh <statements.sql> <versions.txt>}
VERSIONS=${2:?usage: corpus.sh <statements.sql> <versions.txt>}
HERE=$(cd "$(dirname "$0")" && pwd)
MYSQL_IMAGE=${MYSQL_IMAGE:-mysql@sha256:563602a18ffd5be220968e8508d84c9dcd80fbffe69e28af51572db29e3285b2}
PHP_IMAGE=${WORDPRESS_IMAGE:-wordpress@sha256:a4447c867c8fd23389f3fd39e5de0d5b0a4536e1f95472fa580fb036a2688a0e}
# DOCKER may be several words, e.g. DOCKER="sudo docker".
DOCKER=${DOCKER:-docker}
NAME=nano-wordpress-oracle-$$
WORK=$(mktemp -d)
cleanup() {
  $DOCKER rm -f "$NAME" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

awk '!seen[$0]++' "$STATEMENTS" > "$WORK/distinct.sql"

$DOCKER run --rm -d --name "$NAME" -e MYSQL_ROOT_PASSWORD=oracle -e MYSQL_DATABASE=wordpress "$MYSQL_IMAGE" >/dev/null
for _ in $(seq 1 600); do
  $DOCKER exec "$NAME" mysql -h127.0.0.1 -uroot -poracle -e 'SELECT 1' wordpress >/dev/null 2>&1 && break
  sleep 1
done
MYSQL_VERSION=$($DOCKER exec "$NAME" mysql -h127.0.0.1 -uroot -poracle -N -e 'SELECT VERSION()' 2>/dev/null) \
  || { echo "MySQL did not start" >&2; exit 1; }
$DOCKER run --rm -i --network "container:$NAME" "$PHP_IMAGE" \
  php -r "$(sed '1d' "$HERE/replay.php")" 127.0.0.1 3306 root oracle wordpress \
  < "$WORK/distinct.sql" > "$WORK/answers.tsv" 2> "$WORK/mysql-errors.txt" \
  || { echo "the replay against MySQL failed:" >&2; cat "$WORK/mysql-errors.txt" >&2; exit 1; }
[ "$(wc -l < "$WORK/answers.tsv")" = "$(wc -l < "$WORK/distinct.sql")" ] \
  || { echo "MySQL answered $(wc -l < "$WORK/answers.tsv") of $(wc -l < "$WORK/distinct.sql") statements" >&2; exit 1; }

echo "# Statements WordPress core sent in one run of tests/conformance/apps/wordpress/run.sh (the install,"
echo "# page loads, a search, the archive, the feed, wp-cron, and with wp-cli: a post, a page, a comment, a"
echo "# term, an option, one plugin activation, the lists and an export), each distinct statement once, in"
echo "# the order it was first sent. Written by tests/conformance/apps/wordpress/corpus.sh: do not edit by"
echo "# hand. The gap marks are set by: WORDPRESS_CORPUS_MARK=1 cargo test --test mysql_wordpress_corpus"
echo "#"
grep -v -i '^client:\|^server:' "$VERSIONS" | sed 's/^/#   /'
echo "#   expectations from: MySQL $MYSQL_VERSION ($MYSQL_IMAGE)"
echo "#"
echo "# One statement per line: <expectation><TAB><statement>. In a statement a backslash, a line feed and"
echo '# a carriage return are written \\, \n and \r.'
echo "#   ok:N    MySQL runs it and returns N rows (a result set) or affects N rows (a write): so must this server."
echo "#   ok      as ok:N, without the count (it depends on the clock)."
echo "#   err     MySQL refuses it too (WordPress probes for tables that do not exist yet): must be an error."
echo "#   gap     MySQL runs it; this server refuses it,"
echo "#   gap:N   or MySQL returns/affects N rows and this server answers with another count."
echo "#   gaperr  MySQL refuses it; this server runs it."
echo "#           The test fails when a gap starts answering as MySQL does,"
echo "#           so that the entry is unmarked on purpose."
echo "#"
# A row count that depends on the clock is not pinned.
awk -F'\t' 'BEGIN { OFS = "\t" }
  toupper($0) ~ /NOW\(|CURRENT_TIMESTAMP|UNIX_TIMESTAMP\(|CURDATE\(|RAND\(/ { sub(/^ok:[0-9-]+/, "ok", $1) }
  { print }' "$WORK/answers.tsv"
