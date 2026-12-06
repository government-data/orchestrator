-- A run cut because a service it needs (the core, the SQL engine) did not answer is
-- `dependency`, no longer `system`, which stays for the operating system
-- ending the engine (decision 0011). The check only gains a value.
ALTER TABLE runs DROP CONSTRAINT runs_interruption_check;
ALTER TABLE runs ADD CONSTRAINT runs_interruption_check
    CHECK (interruption IN ('system', 'dependency', 'runner_stopped', 'runner_restarted',
                            'runner_lost', 'runner_isolated', 'low_disk'));
