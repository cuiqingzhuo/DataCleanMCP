#!/bin/sh
set -eu

for database in temporal temporal_visibility; do
    case "$database" in
        temporal) schema=temporal ;;
        temporal_visibility) schema=visibility ;;
    esac
    temporal-sql-tool --plugin postgres12 --ep temporal-db -u temporal -p 5432 --db "$database" setup-schema -v 0.0
    temporal-sql-tool --plugin postgres12 --ep temporal-db -u temporal -p 5432 --db "$database" \
        update-schema -d "/etc/temporal/schema/postgresql/v12/$schema/versioned"
done
