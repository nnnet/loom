-- The one-time steps of a deployment's first boot under the Postgres authority
-- (`server/core/mode_steps.py`): a row per step that has started. While the step runs,
-- `cursor` holds the last key its copy committed, so a boot cut off goes on from there;
-- the transaction that sets `passed_at` sets `cursor` to NULL, so a passed step keeps
-- only its name and time.
CREATE TABLE IF NOT EXISTS loom.mode_step_passes (
    step text COLLATE "C" PRIMARY KEY,
    cursor jsonb,
    passed_at timestamptz
);
