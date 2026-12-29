-- One preparation lease owns each unpublished generation. Never reuse its
-- object key on takeover: a timed-out provider request can still complete.
ALTER TABLE cell_evaluator_artifacts ADD COLUMN writer uuid;
CREATE INDEX cell_evaluator_writer ON cell_evaluator_artifacts (tenant_id,writer)
    WHERE state='staging';
