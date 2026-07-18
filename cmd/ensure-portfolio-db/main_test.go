package main

import (
	"database/sql"
	"errors"
	"testing"
)

type atomicMigrationTx struct {
	bodyApplied   bool
	ledgerApplied bool
	failLedger    bool
	committed     bool
	rolledBack    bool
}

func (tx *atomicMigrationTx) Exec(query string, _ ...any) (sql.Result, error) {
	if query == "migration body" {
		tx.bodyApplied = true
		return fakeSQLResult(1), nil
	}
	if tx.failLedger {
		return nil, errors.New("injected ledger failure")
	}
	tx.ledgerApplied = true
	return fakeSQLResult(1), nil
}

func (tx *atomicMigrationTx) Commit() error {
	tx.committed = true
	return nil
}

func (tx *atomicMigrationTx) Rollback() error {
	tx.rolledBack = true
	tx.bodyApplied = false
	tx.ledgerApplied = false
	return nil
}

type fakeSQLResult int64

func (r fakeSQLResult) LastInsertId() (int64, error) { return int64(r), nil }
func (r fakeSQLResult) RowsAffected() (int64, error) { return int64(r), nil }

func TestApplyMigrationAtomicallyRollsBackPortfolioBodyWhenLedgerFails(t *testing.T) {
	tx := &atomicMigrationTx{failLedger: true}
	err := applyMigrationAtomically(func() (migrationTransaction, error) { return tx, nil }, "0003.sql", "migration body")
	if err == nil || !tx.rolledBack || tx.committed || tx.bodyApplied || tx.ledgerApplied {
		t.Fatalf("err=%v tx=%#v", err, tx)
	}
}

func TestApplyMigrationAtomicallyCommitsPortfolioBodyAndLedger(t *testing.T) {
	tx := &atomicMigrationTx{}
	if err := applyMigrationAtomically(func() (migrationTransaction, error) { return tx, nil }, "0003.sql", "migration body"); err != nil {
		t.Fatal(err)
	}
	if !tx.committed || tx.rolledBack || !tx.bodyApplied || !tx.ledgerApplied {
		t.Fatalf("tx=%#v", tx)
	}
}
