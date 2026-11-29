ALTER TABLE events DROP COLUMN IF EXISTS ingested_by_user_id;

ALTER TABLE delivery_attempts ALTER COLUMN id SET DEFAULT gen_random_uuid();
ALTER TABLE deliveries        ALTER COLUMN id SET DEFAULT gen_random_uuid();
ALTER TABLE events            ALTER COLUMN id SET DEFAULT gen_random_uuid();
ALTER TABLE webhook_endpoints ALTER COLUMN id SET DEFAULT gen_random_uuid();
ALTER TABLE api_keys          ALTER COLUMN id SET DEFAULT gen_random_uuid();
ALTER TABLE users             ALTER COLUMN id SET DEFAULT gen_random_uuid();
ALTER TABLE organizations     ALTER COLUMN id SET DEFAULT gen_random_uuid();

DROP FUNCTION IF EXISTS hookflow_uuidv7();
