-- Account -> portfolio hard cut compatibility.
--
-- Existing local order databases may already have 0006/0007 recorded in
-- schema_migrations from before the rename. Editing those old migration files
-- updates fresh installs, but it does not change applied schemas, so the order
-- history queries can see "column portfolio_id does not exist". Rename the
-- historical columns in-place while staying harmless on fresh DBs.

DO $$
BEGIN
    IF to_regclass('order_intents') IS NOT NULL
       AND EXISTS (
           SELECT 1 FROM information_schema.columns
           WHERE table_schema = current_schema()
             AND table_name = 'order_intents'
             AND column_name = 'account_id'
       )
       AND NOT EXISTS (
           SELECT 1 FROM information_schema.columns
           WHERE table_schema = current_schema()
             AND table_name = 'order_intents'
             AND column_name = 'portfolio_id'
       ) THEN
        ALTER TABLE order_intents
            RENAME COLUMN account_id TO portfolio_id;
    END IF;
END $$;

DO $$
BEGIN
    IF to_regclass('order_lifecycle_events') IS NOT NULL
       AND EXISTS (
           SELECT 1 FROM information_schema.columns
           WHERE table_schema = current_schema()
             AND table_name = 'order_lifecycle_events'
             AND column_name = 'account_id'
       )
       AND NOT EXISTS (
           SELECT 1 FROM information_schema.columns
           WHERE table_schema = current_schema()
             AND table_name = 'order_lifecycle_events'
             AND column_name = 'portfolio_id'
       ) THEN
        ALTER TABLE order_lifecycle_events
            RENAME COLUMN account_id TO portfolio_id;
    END IF;
END $$;
