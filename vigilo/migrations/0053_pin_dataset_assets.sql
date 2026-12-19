-- Exact pre-write reservations for one bounded group of private objects.
-- Only the group's first reference occupies the ordinary ledger slot.
ALTER TABLE dataset_upload_objects
    DROP CONSTRAINT dataset_upload_objects_kind_check,
    ADD CONSTRAINT dataset_upload_objects_kind_check
        CHECK (kind IN ('segment','index','source','manifest','probe','assets')),
    ADD COLUMN asset_members jsonb,
    ADD CONSTRAINT dataset_asset_batch CHECK (
        (kind <> 'assets' AND asset_members IS NULL) OR
        (kind = 'assets' AND asset_members IS NOT NULL AND jsonb_typeof(asset_members) = 'array'
         AND jsonb_array_length(asset_members) < 64 AND octet_length(asset_members::text) <= 131072)
    );

-- Resume must rebuild the same reservations even after another publication.
ALTER TABLE dataset_uploads ADD COLUMN asset_base_revision bigint CHECK (asset_base_revision >= 0);

-- The digest tree lives in blob storage. One scoped revision per publication
-- prevents concurrent writers from silently forking the reusable inventory.
ALTER TABLE dataset_catalog
    ADD COLUMN asset_dataset_id uuid,
    ADD COLUMN asset_revision bigint,
    ADD COLUMN asset_root jsonb,
    ADD CONSTRAINT dataset_asset_root CHECK (
        (asset_root IS NULL AND asset_dataset_id IS NULL AND asset_revision IS NULL) OR
        (asset_root IS NOT NULL AND asset_dataset_id IS NOT NULL AND asset_revision IS NOT NULL
         AND asset_revision > 0 AND octet_length(asset_root::text) <= 8192)
    );

CREATE UNIQUE INDEX dataset_asset_revision
    ON dataset_catalog (tenant_id, storage_alias, binding_hash, asset_dataset_id, asset_revision DESC)
    WHERE asset_revision IS NOT NULL;
