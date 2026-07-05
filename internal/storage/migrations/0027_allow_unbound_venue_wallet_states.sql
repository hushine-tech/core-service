ALTER TABLE venue_wallet_states
    ALTER COLUMN portfolio_id DROP NOT NULL;

ALTER TABLE venue_wallet_states
    DROP CONSTRAINT IF EXISTS venue_wallet_states_portfolio_id_fkey;

ALTER TABLE venue_wallet_states
    ADD CONSTRAINT venue_wallet_states_portfolio_id_fkey
    FOREIGN KEY (portfolio_id) REFERENCES portfolios(portfolio_id) ON DELETE SET NULL;
