DROP INDEX idx_evaluator_results_run_attempt;

CREATE INDEX idx_evaluator_results_run_attempt
    ON evaluator_results(run_id, run_shard, attempt_id, id);
