DO $policy$
DECLARE name TEXT;
BEGIN
  FOREACH name IN ARRAY ARRAY['uploads','versions','plans','jobs','outbox','audit','rate_buckets']
  LOOP
    EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', name);
    EXECUTE format('ALTER TABLE %I FORCE ROW LEVEL SECURITY', name);
    EXECUTE format(
      'CREATE POLICY tenant_scope ON %I TO dataclean_app USING (tenant = current_setting(''dataclean.tenant'', true)) WITH CHECK (tenant = current_setting(''dataclean.tenant'', true))',
      name);
  END LOOP;
END
$policy$;

GRANT USAGE ON SCHEMA public TO dataclean_app, dataclean_scheduler;
GRANT SELECT, INSERT, UPDATE ON uploads, versions, plans, jobs, rate_buckets TO dataclean_app;
GRANT INSERT, SELECT ON outbox, audit TO dataclean_app;
GRANT SELECT ON jobs, outbox, uploads, versions, rate_buckets TO dataclean_scheduler;
GRANT UPDATE (delivered) ON outbox TO dataclean_scheduler;
GRANT DELETE ON rate_buckets TO dataclean_scheduler;
CREATE POLICY scheduler_read ON jobs FOR SELECT TO dataclean_scheduler USING (true);
CREATE POLICY scheduler_read ON uploads FOR SELECT TO dataclean_scheduler USING (true);
CREATE POLICY scheduler_read ON versions FOR SELECT TO dataclean_scheduler USING (true);
CREATE POLICY scheduler_read ON rate_buckets FOR SELECT TO dataclean_scheduler USING (true);
CREATE POLICY scheduler_prune ON rate_buckets FOR DELETE TO dataclean_scheduler USING (true);
CREATE POLICY scheduler_read ON outbox FOR SELECT TO dataclean_scheduler USING (true);
CREATE POLICY scheduler_deliver ON outbox FOR UPDATE TO dataclean_scheduler USING (true) WITH CHECK (true);
