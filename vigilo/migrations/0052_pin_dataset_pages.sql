-- Page boundaries are planning hints. Reuse still requires an exact verified
-- object claim in the same tenant, storage binding and dataset.
ALTER TABLE dataset_uploads
    ADD COLUMN base_upload_id uuid,
    ADD COLUMN finalized_at timestamptz;

CREATE INDEX dataset_upload_page_base ON dataset_uploads
    (tenant_id, binding_hash, (identity->>'dataset_id'), finalized_at DESC, id DESC)
    WHERE status = 'finalized';

ALTER TABLE dataset_upload_objects
    ADD COLUMN first_case_id uuid,
    ADD COLUMN end_case_id uuid;

CREATE UNIQUE INDEX dataset_page_first ON dataset_upload_objects (upload_id, first_case_id)
    WHERE first_case_id IS NOT NULL;
CREATE UNIQUE INDEX dataset_page_end ON dataset_upload_objects (upload_id, end_case_id)
    WHERE end_case_id IS NOT NULL;
